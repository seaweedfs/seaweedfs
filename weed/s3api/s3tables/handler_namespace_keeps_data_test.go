package s3tables

import (
	"context"
	"fmt"
	"net/http"
	"path"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

// replaceAfterLookupClient swaps the entry at dir/name for a file as soon as
// its nth lookup has returned, so the next read finds a file where the one
// before it found a directory.
type replaceAfterLookupClient struct {
	filer_pb.SeaweedFilerClient
	f       *s3tablestest.MemFiler
	dir     string
	name    string
	nth     int
	lookups int
}

func (c *replaceAfterLookupClient) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest, opts ...grpc.CallOption) (*filer_pb.LookupDirectoryEntryResponse, error) {
	resp, err := c.SeaweedFilerClient.LookupDirectoryEntry(ctx, req, opts...)
	if req.Directory == c.dir && req.Name == c.name {
		c.lookups++
		if c.lookups == c.nth {
			c.f.PutFile(c.dir, c.name, time.Now())
		}
	}
	return resp, err
}

const keptDataFile = "part-0.parquet"

// keptDataDir is where the renamed table's data stays: a rename is catalog-only,
// so the destination keeps pointing at the original table directory.
func keptDataDir() string {
	return path.Join(GetTablePath(renameTestBucket, "ns", "t"), "data")
}

func listedNamespaces(t *testing.T, m *Manager, fs *s3tablestest.MemFiler) []string {
	t.Helper()
	resp := &ListNamespacesResponse{}
	require.NoError(t, m.Execute(assignedCtx(), NewManagerClient(fs.Client), "ListNamespaces",
		&ListNamespacesRequest{TableBucketARN: mustBucketARN(t)}, resp, ""))
	names := make([]string, 0, len(resp.Namespaces))
	for _, namespace := range resp.Namespaces {
		names = append(names, flattenNamespace(namespace.Namespace))
	}
	return names
}

// renameTableToNs2 moves ns/t to ns2/t, which leaves ns/t behind as a directory
// without a record.
func renameTableToNs2(t *testing.T, m *Manager, fs *s3tablestest.MemFiler) {
	t.Helper()
	requireOK(t, m, fs, "CreateNamespace", &CreateNamespaceRequest{
		TableBucketARN: mustBucketARN(t),
		Namespace:      []string{"ns2"},
	})
	requireOK(t, m, fs, "RenameTable", &RenameTableRequest{
		TableBucketARN:  mustBucketARN(t),
		SourceNamespace: []string{"ns"},
		SourceName:      "t",
		DestNamespace:   []string{"ns2"},
		DestName:        "t",
	})
	require.NotNil(t, fs.Get(GetNamespacePath(renameTestBucket, "ns"), "t"), "the renamed-away directory is the leftover under test")
}

// startDeletedNamespaceWithRenamedData renames ns/t to ns2/t, then deletes ns.
// The table's data file sits under ns/t, where the renamed table still reads it.
func startDeletedNamespaceWithRenamedData(t *testing.T) (*s3tablestest.MemFiler, *Manager) {
	t.Helper()
	fs, m := startRenameManager(t)
	fs.PutFile(keptDataDir(), keptDataFile, time.Now())
	renameTableToNs2(t, m, fs)
	requireOK(t, m, fs, "DeleteNamespace", deleteNamespaceRequest(t))
	return fs, m
}

// A rename leaves the source table directory behind, holding the data the
// renamed table still points at. Deleting the namespace must not take it: the
// namespace stops existing, and the directory stays with the data under it.
func TestDeleteNamespaceKeepsRenamedTableData(t *testing.T) {
	fs, m := startDeletedNamespaceWithRenamedData(t)

	status, resp := runHandler(t, m, fs.Client, "GetNamespace", &GetNamespaceRequest{
		TableBucketARN: mustBucketARN(t),
		Namespace:      []string{"ns"},
	})
	assert.Equal(t, http.StatusNotFound, status, "%+v", resp)
	assert.Equal(t, ErrCodeNoSuchNamespace, resp.Type, "%+v", resp)
	assert.Equal(t, []string{"ns2"}, listedNamespaces(t, m, fs))

	assert.NotNil(t, fs.Get(keptDataDir(), keptDataFile), "the renamed table's data must survive")
	kept := fs.Get(GetTableBucketPath(renameTestBucket), "ns")
	require.NotNil(t, kept, "the directory holding the data must stay")
	for _, key := range s3tablesExtendedKeys {
		assert.NotContains(t, kept.Extended, key, "the kept directory must carry no catalog attribute, claim included")
	}

	status, resp = runHandler(t, m, fs.Client, "GetTable", &GetTableRequest{
		TableBucketARN: mustBucketARN(t),
		Namespace:      []string{"ns2"},
		Name:           "t",
	})
	assert.Equal(t, http.StatusOK, status, "the renamed table must still resolve: %+v", resp)
}

// The kept directory is not a namespace, so every call that names it answers
// NoSuchNamespace and writes nothing to it.
func TestKeptDirectoryIsNoSuchNamespace(t *testing.T) {
	fs, m := startDeletedNamespaceWithRenamedData(t)
	before := extendedOf(t, fs, GetTableBucketPath(renameTestBucket), "ns")

	ops := []struct {
		operation string
		input     interface{}
	}{
		{"GetNamespace", &GetNamespaceRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}}},
		{"UpdateNamespace", &UpdateNamespaceRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Properties: map[string]string{"k": "v"}}},
		{"DeleteNamespace", deleteNamespaceRequest(t)},
	}
	for _, op := range ops {
		t.Run(op.operation, func(t *testing.T) {
			status, resp := runHandler(t, m, fs.Client, op.operation, op.input)
			assert.Equal(t, http.StatusNotFound, status, "%+v", resp)
			assert.Equal(t, ErrCodeNoSuchNamespace, resp.Type, "%+v", resp)
		})
	}

	assert.Equal(t, before, extendedOf(t, fs, GetTableBucketPath(renameTestBucket), "ns"), "the kept directory must not be written to")
	assert.NotNil(t, fs.Get(keptDataDir(), keptDataFile))
}

// Directories with no file under them at any depth are not worth keeping, so a
// namespace left with only those is removed whole, as before.
func TestDeleteNamespaceRemovesEmptyLeftovers(t *testing.T) {
	fs, m := startRenameManager(t)
	renameTableToNs2(t, m, fs)

	requireOK(t, m, fs, "DeleteNamespace", deleteNamespaceRequest(t))

	assert.Nil(t, fs.Get(GetTableBucketPath(renameTestBucket), "ns"), "a namespace holding no file is removed")
	assert.Nil(t, fs.Get(GetNamespacePath(renameTestBucket, "ns"), "t"))
	assert.Equal(t, []string{"ns2"}, listedNamespaces(t, m, fs))
}

// An upload through the S3 API takes no claim, so it can arrive once the scan
// has found no file in the namespace. Wherever the file lands, the directory is
// kept as it is for a file the scan saw, and the directories above the file
// carry no claim of the delete afterwards.
func TestDeleteNamespaceKeepsAFileUploadedAfterTheScan(t *testing.T) {
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	cases := []struct {
		name string
		seed func(fs *s3tablestest.MemFiler)
		dir  string
	}{
		{"into a scanned directory", func(fs *s3tablestest.MemFiler) {}, keptDataDir()},
		{"into a new directory", func(fs *s3tablestest.MemFiler) {}, path.Join(nsPath, "new", "data")},
		{"under an unfinished create", func(fs *s3tablestest.MemFiler) {
			orphanMarkedRecord(fs, nsPath, "t")
		}, keptDataDir()},
		{"under a hidden file", func(fs *s3tablestest.MemFiler) {
			fs.PutFile(nsPath, ".DS_Store", time.Now())
		}, path.Join(nsPath, ".DS_Store", "data")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fs, m := startRenameManager(t)
			renameTableToNs2(t, m, fs)
			tc.seed(fs)
			top := path.Dir(tc.dir)
			var before map[string][]byte
			fs.BeforeDelete = func() {
				// The filer creates the missing directories above an upload.
				if entry := fs.Get(nsPath, path.Base(top)); entry == nil || !entry.IsDirectory {
					fs.Put(nsPath, path.Base(top), nil)
					fs.Put(top, path.Base(tc.dir), nil)
				}
				fs.PutFile(tc.dir, keptDataFile, time.Now())
			}
			if fs.Get(nsPath, path.Base(top)) != nil {
				before = extendedOf(t, fs, nsPath, path.Base(top))
			}

			requireOK(t, m, fs, "DeleteNamespace", deleteNamespaceRequest(t))

			assert.NotNil(t, fs.Get(tc.dir, keptDataFile), "the uploaded file must survive")
			assert.Empty(t, extendedOf(t, fs, top, path.Base(tc.dir)), "no claim stays on the file's directory")
			assert.Equal(t, before[ExtendedKeyDeleting], extendedOf(t, fs, nsPath, path.Base(top))[ExtendedKeyDeleting], "nor on the one above, which keeps a create's mark")
			assert.Empty(t, extendedOf(t, fs, GetTableBucketPath(renameTestBucket), "ns"), "the kept directory is no namespace")
			assert.Equal(t, []string{"ns2"}, listedNamespaces(t, m, fs))
		})
	}
}

// A "dir/" marker is an object kept on the directory entry itself, and it does
// not carry the prefix-object mark. When one is uploaded between the read and
// the write of the directory's claim, the claim must not put the bare directory
// back in its place.
func TestDeleteNamespaceKeepsAMarkerUploadedAfterTheScan(t *testing.T) {
	tablePath := GetTablePath(renameTestBucket, "ns", "t")
	for _, key := range []string{s3_constants.ExtETagKey, s3_constants.ExtAmzOwnerKey} {
		t.Run(key, func(t *testing.T) {
			fs, m := startRenameManager(t)
			renameTableToNs2(t, m, fs)
			fs.OnUpdate = func(dir, name string) {
				if dir != tablePath || name != "data" {
					return
				}
				fs.OnUpdate = nil
				_, err := fs.Client.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{
					Directory: dir,
					Entry: &filer_pb.Entry{
						Name:        name,
						IsDirectory: true,
						Attributes:  &filer_pb.FuseAttributes{Mime: s3_constants.FolderMimeType},
						Extended:    map[string][]byte{key: []byte("v")},
					},
				})
				assert.NoError(t, err)
			}

			requireOK(t, m, fs, "DeleteNamespace", deleteNamespaceRequest(t))

			marker := fs.Get(tablePath, "data")
			require.NotNil(t, marker, "the marker must survive")
			assert.True(t, marker.IsDirectoryKeyObject())
			assert.Equal(t, []string{"ns2"}, listedNamespaces(t, m, fs))
		})
	}
}

// eachDeleteClient runs before ahead of every delete, with its number.
type eachDeleteClient struct {
	filer_pb.SeaweedFilerClient
	before  func(n int)
	deletes int
}

func (c *eachDeleteClient) DeleteEntry(ctx context.Context, req *filer_pb.DeleteEntryRequest, opts ...grpc.CallOption) (*filer_pb.DeleteEntryResponse, error) {
	c.deletes++
	c.before(c.deletes)
	return c.SeaweedFilerClient.DeleteEntry(ctx, req, opts...)
}

// A table leaves the namespace while the delete scans it: its directory was
// listed empty, and its record is gone when the scan gets to it. The first file
// of the table then arrives ahead of one of the deletes, whichever it is.
func TestDeleteNamespaceKeepsFilesOfATableRenamedDuringTheScan(t *testing.T) {
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	for step := 1; ; step++ {
		fs, m := startRenameManager(t)
		dropSeedTable(t, m, fs)
		requireOK(t, m, fs, "CreateNamespace", &CreateNamespaceRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns2"}})
		requireOK(t, m, fs, "CreateTable", &CreateTableRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "z", Format: FormatIceberg,
			MetadataLocation: renameLocation("ns/a-data/metadata/v1.metadata.json")})
		dataDir := path.Join(nsPath, "a-data")
		fs.Put(nsPath, "a-data", nil)
		fs.Put(dataDir, "data", nil)
		fs.OnLookup = func(dir, name string) {
			if path.Join(dir, name) != dataDir {
				return
			}
			// the scan looks into a-data
			fs.OnLookup = nil
			requireOK(t, m, fs, "RenameTable", &RenameTableRequest{TableBucketARN: mustBucketARN(t),
				SourceNamespace: []string{"ns"}, SourceName: "z", DestNamespace: []string{"ns2"}, DestName: "z"})
		}
		client := &pagedListClient{eachDeleteClient{SeaweedFilerClient: fs.Client}}
		client.before = func(n int) {
			if n == step {
				putLockedFile(t, fs, path.Join(dataDir, "data"), keptDataFile, nil)
			}
		}

		status, resp := runHandler(t, m, client, "DeleteNamespace", deleteNamespaceRequest(t))

		require.Equal(t, http.StatusOK, status, "step %d: %+v", step, resp)
		requireOK(t, m, fs, "GetTable", &GetTableRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns2"}, Name: "z"})
		assert.Equal(t, []string{"ns2"}, listedNamespaces(t, m, fs))
		if client.deletes < step {
			require.Greater(t, step, 1, "the delete deleted nothing")
			assert.Nil(t, fs.Get(GetTableBucketPath(renameTestBucket), "ns"), "an empty namespace is removed")
			return
		}
		assert.NotNil(t, fs.Get(path.Join(dataDir, "data"), keptDataFile), "file written ahead of delete %d", step)
	}
}

// pagedListClient lists one entry a page, so a write can land between two.
type pagedListClient struct{ eachDeleteClient }

func (c *pagedListClient) ListEntries(ctx context.Context, req *filer_pb.ListEntriesRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[filer_pb.ListEntriesResponse], error) {
	req.Limit = 1
	return c.SeaweedFilerClient.ListEntries(ctx, req, opts...)
}

// A hidden file goes with the namespace, unless it was locked since the scan.
func TestDeleteNamespaceKeepsAHiddenFileLockedMeanwhile(t *testing.T) {
	fs, m := startRenameManager(t)
	dropSeedTable(t, m, fs)
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	fs.PutFile(nsPath, ".hidden", time.Now())
	fs.BeforeDelete = func() {
		putLockedFile(t, fs, nsPath, ".hidden", map[string][]byte{s3_constants.ExtLegalHoldKey: []byte(s3_constants.LegalHoldOn)})
	}

	requireOK(t, m, fs, "DeleteNamespace", deleteNamespaceRequest(t))

	assert.NotNil(t, fs.Get(nsPath, ".hidden"))
	assert.Empty(t, listedNamespaces(t, m, fs))
}

// The claim a rename holds on its cleared source refuses the delete, because
// the rename may still put the record back. A claim left on a leftover by a
// delete that died while removing it is different: the retry must go through.
func TestDeleteNamespaceWithAClaimedLeftover(t *testing.T) {
	fs, m := startRenameManager(t)
	renameTableToNs2(t, m, fs)
	nsPath := GetNamespacePath(renameTestBucket, "ns")

	fs.Put(nsPath, "t", map[string][]byte{ExtendedKeyDeleting: []byte("rename")})
	status, resp := runHandler(t, m, fs.Client, "DeleteNamespace", deleteNamespaceRequest(t))
	assert.Equal(t, http.StatusConflict, status, "%+v", resp)
	assert.Equal(t, ErrCodeNamespaceNotEmpty, resp.Type, "%+v", resp)

	plantDeleteClaim(fs, nsPath, "t")
	requireOK(t, m, fs, "DeleteNamespace", deleteNamespaceRequest(t))
	assert.Nil(t, fs.Get(GetTableBucketPath(renameTestBucket), "ns"))
}

// A file that sits deep under a leftover directory, past other empty branches,
// is still found.
func TestDeleteNamespaceKeepsDeeplyNestedData(t *testing.T) {
	fs, m := startRenameManager(t)
	renameTableToNs2(t, m, fs)
	leftover := GetTablePath(renameTestBucket, "ns", "leftover")
	fs.Put(GetNamespacePath(renameTestBucket, "ns"), "leftover", nil)
	fs.Put(leftover, "empty", nil)
	fs.Put(leftover, "year=2026", nil)
	fs.Put(path.Join(leftover, "year=2026"), "month=10", nil)
	fs.PutFile(path.Join(leftover, "year=2026", "month=10"), keptDataFile, time.Now())

	requireOK(t, m, fs, "DeleteNamespace", deleteNamespaceRequest(t))

	assert.NotNil(t, fs.Get(path.Join(leftover, "year=2026", "month=10"), keptDataFile))
	assert.Equal(t, []string{"ns2"}, listedNamespaces(t, m, fs))
}

// A table's location may sit under a hidden directory of its namespace. Hidden
// entries are never children, but the files under a hidden directory are data
// the renamed table still reads, so they keep the namespace directory too.
func TestDeleteNamespaceKeepsDataUnderAHiddenDirectory(t *testing.T) {
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	hidden := path.Join(nsPath, ".hidden")
	cases := []struct {
		name string
		seed func(fs *s3tablestest.MemFiler)
		kept bool
	}{
		{"files under a hidden directory", func(fs *s3tablestest.MemFiler) {
			fs.Put(nsPath, ".hidden", nil)
			fs.Put(hidden, "data", nil)
			fs.PutFile(path.Join(hidden, "data"), keptDataFile, time.Now())
		}, true},
		{"only empty hidden directories", func(fs *s3tablestest.MemFiler) {
			fs.Put(nsPath, ".hidden", nil)
			fs.Put(hidden, "data", nil)
		}, false},
		{"a hidden file", func(fs *s3tablestest.MemFiler) {
			fs.PutFile(nsPath, ".DS_Store", time.Now())
		}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fs, m := startRenameManager(t)
			renameTableToNs2(t, m, fs)
			tc.seed(fs)

			requireOK(t, m, fs, "DeleteNamespace", deleteNamespaceRequest(t))

			kept := fs.Get(GetTableBucketPath(renameTestBucket), "ns") != nil
			assert.Equal(t, tc.kept, kept, "namespace directory kept")
			if tc.kept {
				assert.NotNil(t, fs.Get(path.Join(hidden, "data"), keptDataFile), "the hidden directory's data must survive")
			}
			assert.Equal(t, []string{"ns2"}, listedNamespaces(t, m, fs))
		})
	}
}

// An unfinished record is no child, but files under the directory it was
// written onto keep the namespace directory.
func TestDeleteNamespaceKeepsDataUnderAnUnfinishedRecord(t *testing.T) {
	cases := []struct {
		operation string
		name      string
		input     interface{}
	}{
		{"CreateTable", "t", createTableRequest(t, "ns", "t")},
		// not onto t: a rename is refused where another table has its files
		{"RenameTable", "upload", &RenameTableRequest{
			TableBucketARN:  mustBucketARN(t),
			SourceNamespace: []string{"ns2"},
			SourceName:      "other",
			DestNamespace:   []string{"ns"},
			DestName:        "upload",
		}},
	}
	for _, tc := range cases {
		t.Run(tc.operation, func(t *testing.T) {
			fs, m := startRenameManager(t)
			renameTableToNs2(t, m, fs)
			dir := GetTablePath(renameTestBucket, "ns", tc.name)
			fs.Put(GetNamespacePath(renameTestBucket, "ns"), tc.name, nil)
			fs.Put(dir, "data", nil)
			fs.PutFile(path.Join(dir, "data"), keptDataFile, time.Now())
			requireOK(t, m, fs, "CreateTable", createTableRequest(t, "ns2", "other"))
			client := newPausedAfterWriteClient(fs.Client, dir)
			written := startHandler(t, m, client, tc.operation, tc.input)
			waitForPause(t, client.reached, written)

			status, resp := runHandler(t, m, fs.Client, "DeleteNamespace", deleteNamespaceRequest(t))
			close(client.release)
			write := <-written

			require.Equal(t, http.StatusOK, status, "%+v", resp)
			assert.Equal(t, http.StatusNotFound, write.status, "%+v", write.resp)
			assert.NotNil(t, fs.Get(path.Join(dir, "data"), keptDataFile), "the data must survive")
			kept := fs.Get(GetNamespacePath(renameTestBucket, "ns"), tc.name)
			require.NotNil(t, kept, "the directory holding the data must stay")
			assert.NotContains(t, kept.Extended, ExtendedKeyMetadata, "the write must back its record out")
			assert.Equal(t, []string{"ns2"}, listedNamespaces(t, m, fs))
		})
	}
}

// A create's mark on a file of the namespace does not stop it being a child.
func TestDeleteNamespaceCountsAFileUnderAnUnfinishedRecord(t *testing.T) {
	fs, m := startRenameManager(t)
	dropSeedTable(t, m, fs)
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	fs.PutFile(nsPath, lateEntry, time.Now())
	client := newPausedAfterWriteClient(fs.Client, GetTablePath(renameTestBucket, "ns", lateEntry))
	created := startHandler(t, m, client, "CreateTable", createTableRequest(t, "ns", lateEntry))
	waitForPause(t, client.reached, created)

	status, resp := runHandler(t, m, fs.Client, "DeleteNamespace", deleteNamespaceRequest(t))
	close(client.release)
	<-created

	assert.Equal(t, http.StatusConflict, status, "%+v", resp)
	assert.Equal(t, ErrCodeNamespaceNotEmpty, resp.Type)
	assert.NotNil(t, fs.Get(nsPath, lateEntry))
}

// The walk follows a directory's later pages. With more children than one page
// holds, the only file sits past the first page — directly in the leftover, or
// under a directory listed on the second page — and missing it would let the
// delete take the data.
func TestDeleteNamespaceKeepsDataPastTheFirstListingPage(t *testing.T) {
	const children = dirListPageSize + 10
	cases := []struct {
		name string
		put  func(fs *s3tablestest.MemFiler, leftover string)
	}{
		{"file on the second page", func(fs *s3tablestest.MemFiler, leftover string) {
			fs.PutFile(leftover, "z-"+keptDataFile, time.Now())
		}},
		{"file under a directory on the second page", func(fs *s3tablestest.MemFiler, leftover string) {
			fs.PutFile(path.Join(leftover, fmt.Sprintf("d%04d", children-1)), keptDataFile, time.Now())
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fs, m := startRenameManager(t)
			renameTableToNs2(t, m, fs)
			leftover := GetTablePath(renameTestBucket, "ns", "wide")
			fs.Put(GetNamespacePath(renameTestBucket, "ns"), "wide", nil)
			for i := 0; i < children; i++ {
				fs.Put(leftover, fmt.Sprintf("d%04d", i), nil)
			}
			tc.put(fs, leftover)

			requireOK(t, m, fs, "DeleteNamespace", deleteNamespaceRequest(t))

			require.NotNil(t, fs.Get(GetTableBucketPath(renameTestBucket), "ns"), "the directory holding the data must stay")
			assert.Equal(t, []string{"ns2"}, listedNamespaces(t, m, fs))
		})
	}
}

// listContextClient remembers the context of every listing it serves.
type listContextClient struct {
	filer_pb.SeaweedFilerClient
	contexts []context.Context
}

func (c *listContextClient) ListEntries(ctx context.Context, in *filer_pb.ListEntriesRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[filer_pb.ListEntriesResponse], error) {
	c.contexts = append(c.contexts, ctx)
	return c.SeaweedFilerClient.ListEntries(ctx, in, opts...)
}

// The walk stops at the first file with a page still unread. Its listings must
// end with the call, not with the request, so the filer stops producing that page.
func TestDirHoldsFilesEndsItsListings(t *testing.T) {
	fs, _ := startRenameManager(t)
	leftover := GetTablePath(renameTestBucket, "ns", "leftover")
	fs.Put(leftover, "a-dir", nil)
	fs.PutFile(leftover, "b-file", time.Now())
	fs.PutFile(leftover, "c-file", time.Now())
	client := &listContextClient{SeaweedFilerClient: fs.Client}

	holds, err := DirHoldsFiles(context.Background(), client, leftover, time.Time{})

	require.NoError(t, err)
	assert.True(t, holds)
	require.NotEmpty(t, client.contexts)
	for _, ctx := range client.contexts {
		assert.Error(t, ctx.Err(), "a listing must not outlive the walk")
	}
}

// A table still in the namespace keeps it from being deleted, even with a
// leftover directory holding data beside it.
func TestDeleteNamespaceWithTableIsStillNotEmpty(t *testing.T) {
	fs, m := startRenameManager(t)
	fs.PutFile(keptDataDir(), keptDataFile, time.Now())
	fs.Put(GetNamespacePath(renameTestBucket, "ns"), "leftover", nil)
	fs.PutFile(GetTablePath(renameTestBucket, "ns", "leftover"), keptDataFile, time.Now())

	status, resp := runHandler(t, m, fs.Client, "DeleteNamespace", deleteNamespaceRequest(t))
	assert.Equal(t, http.StatusConflict, status, "%+v", resp)
	assert.Equal(t, ErrCodeNamespaceNotEmpty, resp.Type, "%+v", resp)

	namespace := fs.Get(GetTableBucketPath(renameTestBucket), "ns")
	require.NotNil(t, namespace)
	assert.Contains(t, namespace.Extended, ExtendedKeyMetadata, "a refused delete leaves the namespace a namespace")
	assert.NotContains(t, namespace.Extended, ExtendedKeyDeleting, "a refused delete releases its claim")
}

// The name of a deleted namespace is free again even though its directory is
// still there: the create takes the directory back, with no claim stuck on it,
// and the data under it is untouched.
func TestCreateNamespaceTakesBackAKeptDirectory(t *testing.T) {
	fs, m := startDeletedNamespaceWithRenamedData(t)

	requireOK(t, m, fs, "CreateNamespace", &CreateNamespaceRequest{
		TableBucketARN: mustBucketARN(t),
		Namespace:      []string{"ns"},
	})
	requireOK(t, m, fs, "CreateTable", createTableRequest(t, "ns", "x"))

	assert.ElementsMatch(t, []string{"ns", "ns2"}, listedNamespaces(t, m, fs))
	assert.NotNil(t, fs.Get(keptDataDir(), keptDataFile), "the renamed table's data must survive")
	status, resp := runHandler(t, m, fs.Client, "GetTable", &GetTableRequest{
		TableBucketARN: mustBucketARN(t),
		Namespace:      []string{"ns2"},
		Name:           "t",
	})
	assert.Equal(t, http.StatusOK, status, "%+v", resp)

	// The directory is a real namespace again, so a second create is refused.
	status, resp = runHandler(t, m, fs.Client, "CreateNamespace", &CreateNamespaceRequest{
		TableBucketARN: mustBucketARN(t),
		Namespace:      []string{"ns"},
	})
	assert.Equal(t, http.StatusConflict, status, "%+v", resp)
	assert.Equal(t, ErrCodeNamespaceAlreadyExists, resp.Type, "%+v", resp)
}

// A file that replaces the leftover directory while the create is taking it
// over must not end up tagged as a namespace: the create checks the type on the
// entry it writes, and the filer refuses to write a directory over the file.
// The name is the file's now, so the create answers a name conflict.
func TestCreateNamespaceDoesNotTagAFileThatReplacesTheDirectory(t *testing.T) {
	fs, m := startDeletedNamespaceWithRenamedData(t)
	bucketPath := GetTableBucketPath(renameTestBucket)
	// The create looks the name up twice: once to see whether it exists, and
	// once to read the leftover it takes over. The file lands after the second.
	client := &replaceAfterLookupClient{SeaweedFilerClient: fs.Client, f: fs, dir: bucketPath, name: "ns", nth: 2}

	status, resp := runHandler(t, m, client, "CreateNamespace", &CreateNamespaceRequest{
		TableBucketARN: mustBucketARN(t),
		Namespace:      []string{"ns"},
	})

	require.GreaterOrEqual(t, client.lookups, 2, "the replacement has to land after the create's second read")
	assert.Equal(t, http.StatusConflict, status, "%+v", resp)
	assert.Equal(t, ErrCodeNamespaceAlreadyExists, resp.Type, "%+v", resp)
	file := fs.Get(bucketPath, "ns")
	require.NotNil(t, file)
	assert.False(t, file.IsDirectory)
	assert.NotContains(t, file.Extended, ExtendedKeyMetadata, "the file must not be tagged as a namespace")
}

// Removing the claimed namespace between the scan and the keep is a
// concurrent change: the delete answers a conflict the caller can retry, not
// an internal error.
func TestDeleteNamespaceConflictsWhenTheKeptDirectoryVanishes(t *testing.T) {
	fs, m := startRenameManager(t)
	fs.PutFile(keptDataDir(), keptDataFile, time.Now())
	renameTableToNs2(t, m, fs)

	bucketPath := GetTableBucketPath(renameTestBucket)
	// The delete claims the namespace before it scans, so the next lookup of
	// the claimed directory is the keep's own read — remove it there.
	fs.OnLookup = func(dir, name string) {
		if dir != bucketPath || name != "ns" {
			return
		}
		if entry := fs.Get(dir, name); entry == nil || entry.Extended[ExtendedKeyDeleting] == nil {
			return
		}
		fs.OnLookup = nil
		_, _ = fs.Client.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{
			Directory:    bucketPath,
			Name:         "ns",
			IsRecursive:  true,
			IsDeleteData: true,
		})
	}

	status, resp := runHandler(t, m, fs.Client, "DeleteNamespace", deleteNamespaceRequest(t))

	assert.Equal(t, http.StatusConflict, status, "%+v", resp)
	assert.Equal(t, ErrCodeConflict, resp.Type, "%+v", resp)
	assert.Nil(t, fs.Get(bucketPath, "ns"), "the competing removal keeps the directory it took")
}

// A namespace removed between the claim and the conditional delete is a
// concurrent change too, not a delete this call completed.
func TestDeleteNamespaceConflictsWhenItVanishesBeforeTheDelete(t *testing.T) {
	fs, m := startRenameManager(t)
	renameTableToNs2(t, m, fs)

	bucketPath := GetTableBucketPath(renameTestBucket)
	fs.BeforeDelete = func() {
		_, _ = fs.Client.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{
			Directory:    bucketPath,
			Name:         "ns",
			IsRecursive:  true,
			IsDeleteData: true,
		})
	}

	status, resp := runHandler(t, m, fs.Client, "DeleteNamespace", deleteNamespaceRequest(t))

	assert.Equal(t, http.StatusConflict, status, "%+v", resp)
	assert.Equal(t, ErrCodeConflict, resp.Type, "%+v", resp)
}

// A file is not a leftover directory to take over: the create keeps refusing a
// name a file already holds.
func TestCreateNamespaceRefusesAFileInTheWay(t *testing.T) {
	fs, m := startRenameManager(t)
	fs.PutFile(GetTableBucketPath(renameTestBucket), "occupied", time.Now())

	status, resp := runHandler(t, m, fs.Client, "CreateNamespace", &CreateNamespaceRequest{
		TableBucketARN: mustBucketARN(t),
		Namespace:      []string{"occupied"},
	})
	assert.Equal(t, http.StatusConflict, status, "%+v", resp)
	assert.Equal(t, ErrCodeNamespaceAlreadyExists, resp.Type, "%+v", resp)
	assert.Empty(t, fs.Get(GetTableBucketPath(renameTestBucket), "occupied").Extended, "the file must not be tagged as a namespace")
}
