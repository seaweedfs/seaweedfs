package s3tables

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"path"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// stepClient runs meanwhile once, ahead of the filer call number step, so a test
// can go through every point of a request at which another one can land.
type stepClient struct {
	filer_pb.SeaweedFilerClient
	step, calls int
	meanwhile   func()
}

func (c *stepClient) call() {
	if c.calls++; c.calls == c.step {
		c.meanwhile()
	}
}

func (c *stepClient) LookupDirectoryEntry(ctx context.Context, in *filer_pb.LookupDirectoryEntryRequest, opts ...grpc.CallOption) (*filer_pb.LookupDirectoryEntryResponse, error) {
	c.call()
	return c.SeaweedFilerClient.LookupDirectoryEntry(ctx, in, opts...)
}

func (c *stepClient) ListEntries(ctx context.Context, in *filer_pb.ListEntriesRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[filer_pb.ListEntriesResponse], error) {
	c.call()
	return c.SeaweedFilerClient.ListEntries(ctx, in, opts...)
}

func (c *stepClient) CreateEntry(ctx context.Context, in *filer_pb.CreateEntryRequest, opts ...grpc.CallOption) (*filer_pb.CreateEntryResponse, error) {
	c.call()
	return c.SeaweedFilerClient.CreateEntry(ctx, in, opts...)
}

func (c *stepClient) UpdateEntry(ctx context.Context, in *filer_pb.UpdateEntryRequest, opts ...grpc.CallOption) (*filer_pb.UpdateEntryResponse, error) {
	c.call()
	return c.SeaweedFilerClient.UpdateEntry(ctx, in, opts...)
}

func (c *stepClient) DeleteEntry(ctx context.Context, in *filer_pb.DeleteEntryRequest, opts ...grpc.CallOption) (*filer_pb.DeleteEntryResponse, error) {
	c.call()
	return c.SeaweedFilerClient.DeleteEntry(ctx, in, opts...)
}

// atEveryStep runs drop once for each of its filer calls, with a fresh filer
// from setup and meanwhile ahead of that call, and checks the outcome.
func atEveryStep(t *testing.T, setup func(*testing.T) (*s3tablestest.MemFiler, *Manager), operation string, input interface{},
	meanwhile func(*testing.T, *s3tablestest.MemFiler, *Manager), check func(*testing.T, *s3tablestest.MemFiler, *Manager)) {
	t.Helper()
	for step := 1; ; step++ {
		done := false
		t.Run(fmt.Sprintf("call %d", step), func(t *testing.T) {
			fs, m := setup(t)
			client := &stepClient{SeaweedFilerClient: fs.Client, step: step, meanwhile: func() { meanwhile(t, fs, m) }}
			status, resp := runHandler(t, m, client, operation, input)
			assert.Contains(t, []int{http.StatusOK, http.StatusConflict, http.StatusNotFound}, status, "%+v", resp)
			if client.calls < step {
				done = true
				return
			}
			check(t, fs, m)
		})
		if done || t.Failed() {
			return
		}
	}
}

// recordAt is a record of ns/name that keeps its files in ns/dir.
func recordAt(t *testing.T, name, dir, entryType string) map[string][]byte {
	t.Helper()
	meta, err := json.Marshal(tableMetadataInternal{Name: name, Namespace: "ns", Format: FormatIceberg, CreatedAt: time.Now().Add(-time.Minute),
		OwnerAccountID: DefaultAccountID, VersionToken: "tok-" + name, MetadataLocation: renameLocation("ns/" + dir + "/metadata/v1.metadata.json")})
	require.NoError(t, err)
	return map[string][]byte{ExtendedKeyMetadata: meta, ExtendedKeyEntryType: []byte(entryType)}
}

// inAssignedDirectory makes a record of ns one whose directory the catalog picked.
func inAssignedDirectory(t *testing.T, record map[string][]byte, dir string) map[string][]byte {
	t.Helper()
	var meta tableMetadataInternal
	require.NoError(t, json.Unmarshal(record[ExtendedKeyMetadata], &meta))
	meta.WarehouseLocation = renameLocation("ns/" + dir)
	data, err := json.Marshal(meta)
	require.NoError(t, err)
	record[ExtendedKeyMetadata] = data
	return record
}

// putMetadataFile writes the metadata file of a record that keeps its files in
// dir, with the directories above it.
func putMetadataFile(fs *s3tablestest.MemFiler, dir string) {
	if parent, name := splitPath(dir); fs.Get(parent, name) == nil {
		fs.Put(parent, name, nil)
	}
	fs.Put(dir, "metadata", nil)
	fs.PutFile(path.Join(dir, "metadata"), "v1.metadata.json", time.Now())
}

// Two drops of one table or view overlap, and once the second is through, a
// table is registered on the directory it freed. The first one, wherever it is
// by then, leaves that table and its files alone.
func TestOverlappingDropsKeepTheNextOwnersFiles(t *testing.T) {
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	for _, tc := range []struct{ kind, root, token string }{
		{"Table", "data-1", ""}, {"Table", "data-1", "tok-old"}, {"Table", "old", ""}, {"Table", "old", "tok-old"},
		{"View", "data-1", ""}, {"View", "old", ""}, {"View", "old", "tok-old"},
		{"View", "assigned-1", ""}, {"View", "assigned-1", "tok-old"},
	} {
		t.Run(fmt.Sprintf("%s in %s token=%s", tc.kind, tc.root, tc.token), func(t *testing.T) {
			root := path.Join(nsPath, tc.root)
			drop := func(token string) interface{} {
				if tc.kind == "View" {
					return deleteViewRequest(t, "old", token)
				}
				return &DeleteTableRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "old", VersionToken: token}
			}
			registered := false
			atEveryStep(t, func(t *testing.T) (*s3tablestest.MemFiler, *Manager) {
				fs, m := startRenameManager(t)
				registered = false
				record := recordAt(t, "old", tc.root, map[string]string{"Table": EntryTypeTable, "View": EntryTypeView}[tc.kind])
				if tc.root == "assigned-1" {
					record = inAssignedDirectory(t, record, tc.root)
				}
				fs.Put(nsPath, "old", record)
				putMetadataFile(fs, root)
				return fs, m
			}, "Delete"+tc.kind, drop(tc.token), func(t *testing.T, fs *s3tablestest.MemFiler, m *Manager) {
				runHandler(t, m, fs.Client, "Delete"+tc.kind, drop(""))
				putMetadataFile(fs, root)
				status, _ := runHandler(t, m, fs.Client, "RegisterTable", &RegisterTableRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"},
					Name: "next", MetadataLocation: renameLocation("ns/" + tc.root + "/metadata/v1.metadata.json")})
				registered = status == http.StatusOK
			}, func(t *testing.T, fs *s3tablestest.MemFiler, m *Manager) {
				require.True(t, registered, "the second drop frees the directory")
				assert.NotNil(t, fs.Get(path.Join(root, "metadata"), "v1.metadata.json"))
				_, err := runGetTable(t, m, fs, "ns", "next")
				assert.NoError(t, err)
			})
		})
	}
}

// A table is created, or renamed, under the name of the directory a table that
// is being dropped keeps its files in. If it is told that it has the name, it
// keeps it.
func TestDropKeepsARecordWrittenOntoItsLocation(t *testing.T) {
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	for _, tc := range []struct {
		operation string
		input     interface{}
	}{
		{"CreateTable", createTableRequest(t, "ns", "orders")},
		{"RenameTable", &RenameTableRequest{TableBucketARN: mustBucketARN(t), SourceNamespace: []string{"ns"}, SourceName: "src", DestNamespace: []string{"ns"}, DestName: "orders"}},
	} {
		for _, token := range []string{"", "tok-old"} {
			t.Run(tc.operation+" token="+token, func(t *testing.T) {
				written := false
				atEveryStep(t, func(t *testing.T) (*s3tablestest.MemFiler, *Manager) {
					fs, m := startRenameManager(t)
					fs.Put(nsPath, "old", recordAt(t, "old", "orders", EntryTypeTable))
					fs.Put(nsPath, "src", recordAt(t, "src", "src-1", EntryTypeTable))
					fs.Put(nsPath, "orders", nil)
					fs.Put(path.Join(nsPath, "orders"), "data", nil)
					return fs, m
				}, "DeleteTable", &DeleteTableRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "old", VersionToken: token},
					func(t *testing.T, fs *s3tablestest.MemFiler, m *Manager) {
						status, _ := runHandler(t, m, fs.Client, tc.operation, tc.input)
						written = status == http.StatusOK
					}, func(t *testing.T, fs *s3tablestest.MemFiler, m *Manager) {
						name := "orders"
						if !written {
							if tc.operation == "CreateTable" {
								return
							}
							name = "src"
						}
						_, err := runGetTable(t, m, fs, "ns", name)
						assert.NoError(t, err)
					})
			})
		}
	}
}

// Records of an older release can share a directory. The other one keeps its
// files, also when a rename moves it from a namespace the drop has yet to look
// at to one it has looked at already.
func TestDropKeepsFilesOfARecordRenamedMeanwhile(t *testing.T) {
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	for _, kind := range []string{"Table", "View"} {
		for _, root := range []string{"old", "data-1"} {
			t.Run(kind+" in "+root, func(t *testing.T) {
				var input interface{} = deleteTableRequest(t, "old")
				if kind == "View" {
					input = deleteViewRequest(t, "old", "")
				}
				atEveryStep(t, func(t *testing.T) (*s3tablestest.MemFiler, *Manager) {
					fs, m := startRenameManager(t)
					for _, namespace := range []string{"aa", "zz"} {
						requireOK(t, m, fs, "CreateNamespace", &CreateNamespaceRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{namespace}})
					}
					fs.Put(nsPath, "old", recordAt(t, "old", root, map[string]string{"Table": EntryTypeTable, "View": EntryTypeView}[kind]))
					fs.Put(GetNamespacePath(renameTestBucket, "zz"), "shared", recordAt(t, "shared", root, EntryTypeTable))
					putMetadataFile(fs, path.Join(nsPath, root))
					return fs, m
				}, "Delete"+kind, input, func(t *testing.T, fs *s3tablestest.MemFiler, m *Manager) {
					// It may be refused while the drop has the location.
					status, resp := runHandler(t, m, fs.Client, "RenameTable", &RenameTableRequest{TableBucketARN: mustBucketARN(t), SourceNamespace: []string{"zz"}, SourceName: "shared",
						DestNamespace: []string{"aa"}, DestName: "shared"})
					assert.Contains(t, []int{http.StatusOK, http.StatusConflict}, status, "%+v", resp)
				}, func(t *testing.T, fs *s3tablestest.MemFiler, m *Manager) {
					assert.NotNil(t, fs.Get(path.Join(nsPath, root, "metadata"), "v1.metadata.json"))
				})
			})
		}
	}
}

// A rename does not go where another record keeps its files, or has them under
// or above it: a table's directory, and the old name of a renamed table.
func TestRenameRefusesAnotherRecordsDirectory(t *testing.T) {
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	arn := mustBucketARN(t)
	rename := func(fs *s3tablestest.MemFiler, m *Manager, operation, source, dest string) (int, S3TablesError) {
		return runHandler(t, m, fs.Client, operation, &RenameTableRequest{TableBucketARN: arn, SourceNamespace: []string{"ns"}, SourceName: source,
			DestNamespace: []string{"ns"}, DestName: dest})
	}
	for _, kind := range []string{"Table", "View"} {
		t.Run(kind, func(t *testing.T) {
			fs, m := startRenameManager(t)
			renameTableToNs2(t, m, fs)
			fs.Put(nsPath, "orders", recordAt(t, "orders", "orders-1", EntryTypeTable))
			fs.Put(nsPath, "deep", recordAt(t, "deep", "deep-1/sub", EntryTypeTable))
			fs.Put(nsPath, "mine", recordAt(t, "mine", "mine-1", map[string]string{"Table": EntryTypeTable, "View": EntryTypeView}[kind]))
			for _, dest := range []string{"orders-1", "deep-1", "t"} {
				before := fs.Get(nsPath, dest)
				status, resp := rename(fs, m, "Rename"+kind, "mine", dest)
				assert.Equal(t, http.StatusConflict, status, "%s: %+v", dest, resp)
				assert.Equal(t, ErrLocationInUse.Error(), resp.Message)
				assert.Equal(t, before, fs.Get(nsPath, dest), "nothing is written to it")
			}
			assert.Contains(t, fs.Get(nsPath, "mine").Extended, ExtendedKeyMetadata)
			assert.NotContains(t, fs.Get(nsPath, "mine").Extended, ExtendedKeyDeleting)

			// its own directory is free for it
			status, resp := rename(fs, m, "Rename"+kind, "mine", "mine-1")
			assert.Equal(t, http.StatusOK, status, "%+v", resp)
		})
	}

	t.Run("back to the old name", func(t *testing.T) {
		fs, m := startRenameManager(t)
		for _, names := range [][2]string{{"t", "t2"}, {"t2", "t"}} {
			status, resp := rename(fs, m, "RenameTable", names[0], names[1])
			require.Equal(t, http.StatusOK, status, "%+v", resp)
		}
	})

	t.Run("registered during the rename", func(t *testing.T) {
		fs, m := startRenameManager(t)
		client := newPausedAfterWriteClient(fs.Client, path.Join(nsPath, "dest"))
		renamed := startHandler(t, m, client, "RenameTable", &RenameTableRequest{TableBucketARN: arn, SourceNamespace: []string{"ns"}, SourceName: "t",
			DestNamespace: []string{"ns"}, DestName: "dest"})
		waitForPause(t, client.reached, renamed)
		fs.Put(nsPath, "other", recordAt(t, "other", "dest/sub", EntryTypeTable))
		close(client.release)
		result := <-renamed
		assert.Equal(t, http.StatusConflict, result.status, "%+v", result.resp)
		_, err := runGetTable(t, m, fs, "ns", "t")
		assert.NoError(t, err)
	})
}

// A view that is dropped takes the files at its name only if they are its own.
func TestDeleteViewKeepsAnotherRecordsFiles(t *testing.T) {
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	target := path.Join(nsPath, "target")
	for name, tc := range map[string]struct {
		root  string
		other bool
	}{
		// where a rename of an older release could put it
		"on another table's directory": {"mine-1", true},
		"on files of no record":        {"mine-1", false},
		"sharing its directory":        {"target", true},
	} {
		t.Run(name, func(t *testing.T) {
			fs, m := startRenameManager(t)
			putMetadataFile(fs, target)
			fs.Put(nsPath, "target", recordAt(t, "target", tc.root, EntryTypeView))
			if tc.other {
				fs.Put(nsPath, "orders", recordAt(t, "orders", "target", EntryTypeTable))
			}

			requireOK(t, m, fs, "DeleteView", deleteViewRequest(t, "target", ""))

			assert.NotNil(t, fs.Get(path.Join(target, "metadata"), "v1.metadata.json"))
			require.NotNil(t, fs.Get(nsPath, "target"))
			assert.Empty(t, fs.Get(nsPath, "target").Extended, "only the record goes")
		})
	}

	t.Run("an empty name is free again", func(t *testing.T) {
		fs, m := startRenameManager(t)
		for _, dir := range []string{"mine-1", "mine-2"} {
			req := createViewRequest(t, "mine")
			req.MetadataLocation = renameLocation("ns/" + dir + "/metadata/v1.metadata.json")
			requireOK(t, m, fs, "CreateView", req)
			requireOK(t, m, fs, "DeleteView", deleteViewRequest(t, "mine", ""))
			assert.Nil(t, fs.Get(nsPath, "mine"))
		}
	})

	t.Run("its own files go", func(t *testing.T) {
		fs, m := startRenameManager(t)
		putMetadataFile(fs, target)
		fs.Put(nsPath, "target", recordAt(t, "target", "target", EntryTypeView))
		requireOK(t, m, fs, "DeleteView", deleteViewRequest(t, "target", ""))
		assert.Nil(t, fs.Get(nsPath, "target"))
	})
}

// A drop whose claim on the directory of the files is stored, but not answered,
// leaves no claim there.
func TestFailedDropLeavesNoClaimOnItsDirectory(t *testing.T) {
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	fs, m := startRenameManager(t)
	fs.Put(nsPath, "renamed", recordAt(t, "renamed", "old", EntryTypeTable))
	putMetadataFile(fs, path.Join(nsPath, "old"))

	client := &lostAnswerClient{SeaweedFilerClient: fs.Client, name: "old"}
	status, _ := runHandler(t, m, client, "DeleteTable", &DeleteTableRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "renamed"})
	require.Equal(t, http.StatusInternalServerError, status)
	require.True(t, client.lost)
	assert.NotContains(t, fs.Get(nsPath, "old").Extended, ExtendedKeyDeleting)

	requireOK(t, m, fs, "RenameTable", &RenameTableRequest{TableBucketARN: mustBucketARN(t), SourceNamespace: []string{"ns"}, SourceName: "renamed", DestNamespace: []string{"ns"}, DestName: "old"})
}

// lostAnswerClient stores the first update of name and answers with an error.
type lostAnswerClient struct {
	filer_pb.SeaweedFilerClient
	name string
	lost bool
}

func (c *lostAnswerClient) UpdateEntry(ctx context.Context, in *filer_pb.UpdateEntryRequest, opts ...grpc.CallOption) (*filer_pb.UpdateEntryResponse, error) {
	resp, err := c.SeaweedFilerClient.UpdateEntry(ctx, in, opts...)
	if err == nil && in.Entry.Name == c.name && !c.lost {
		c.lost = true
		// Another change follows, so the record is not what was sent here.
		changed := proto.Clone(in.Entry).(*filer_pb.Entry)
		changed.Extended["other"] = []byte("1")
		if _, err := c.SeaweedFilerClient.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{Directory: in.Directory, Entry: changed}); err != nil {
			return nil, err
		}
		return nil, status.Error(codes.Unavailable, "connection lost")
	}
	return resp, err
}
