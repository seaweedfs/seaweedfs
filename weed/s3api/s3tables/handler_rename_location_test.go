package s3tables

import (
	"context"
	"encoding/json"
	"net/http"
	"path"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

// beforeListClient runs hook ahead of every listing.
type beforeListClient struct {
	filer_pb.SeaweedFilerClient
	hook func(dir string)
}

func (c *beforeListClient) ListEntries(ctx context.Context, in *filer_pb.ListEntriesRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[filer_pb.ListEntriesResponse], error) {
	c.hook(in.Directory)
	return c.SeaweedFilerClient.ListEntries(ctx, in, opts...)
}

func renameBetween(t *testing.T, from, to string) *RenameTableRequest {
	return &RenameTableRequest{
		TableBucketARN: mustBucketARN(t), SourceNamespace: []string{from}, SourceName: "t", DestNamespace: []string{to}, DestName: "t",
	}
}

// A table that is renamed while the bucket is listed can be in neither
// listing. Its location still belongs to it.
func TestLocationOfATableBeingRenamedIsTaken(t *testing.T) {
	location := renameLocation("ns/t/metadata/v3.metadata.json")
	for name, run := range map[string]func(t *testing.T, m *Manager, client filer_pb.SeaweedFilerClient) (int, S3TablesError){
		"RegisterTable": func(t *testing.T, m *Manager, client filer_pb.SeaweedFilerClient) (int, S3TablesError) {
			return runHandler(t, m, client, "RegisterTable", &RegisterTableRequest{
				TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "second", MetadataLocation: location,
			})
		},
		"CreateTable": func(t *testing.T, m *Manager, client filer_pb.SeaweedFilerClient) (int, S3TablesError) {
			return runHandler(t, m, client, "CreateTable", &CreateTableRequest{
				TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "second", Format: FormatIceberg, MetadataLocation: location,
			})
		},
		"CreateView": func(t *testing.T, m *Manager, client filer_pb.SeaweedFilerClient) (int, S3TablesError) {
			return runHandler(t, m, client, "CreateView", &CreateViewRequest{
				TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "second", MetadataLocation: location,
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			fs, m := startRenameManager(t)
			requireOK(t, m, fs, "CreateNamespace", &CreateNamespaceRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"first"}})
			at := "ns"
			move := func(to string) (int, S3TablesError) {
				status, resp := runHandler(t, m, fs.Client, "RenameTable", renameBetween(t, at, to))
				if status == http.StatusOK {
					at = to
				}
				return status, resp
			}
			var last int
			// "first" is listed ahead of "ns": the table is in the other one both times.
			client := &beforeListClient{SeaweedFilerClient: fs.Client, hook: func(dir string) {
				switch {
				case dir == GetNamespacePath(renameTestBucket, "first") && at == "first":
					last, _ = move("ns")
				case dir == GetNamespacePath(renameTestBucket, "ns") && at == "ns":
					last, _ = move("first")
				}
			}}

			status, resp := run(t, m, client)
			assert.Equal(t, http.StatusConflict, status, "%+v", resp)
			assert.Equal(t, http.StatusConflict, last, "the rename gives way")
			if entry := fs.Get(GetNamespacePath(renameTestBucket, "ns"), "second"); entry != nil {
				assert.Empty(t, entry.Extended)
			}

			other := map[string]string{"ns": "first", "first": "ns"}[at]
			status, resp = move(other)
			assert.Equal(t, http.StatusOK, status, "the rename works again: %+v", resp)
			_, err := runGetTable(t, m, fs, other, "t")
			assert.NoError(t, err)
		})
	}
}

// Only a record that is being written, and a stage other than its own, stop
// the rename of a table.
func TestRenameGivesWayToAClaimOnItsLocation(t *testing.T) {
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	record := func(extra map[string][]byte) func(t *testing.T, fs *s3tablestest.MemFiler, createdAt time.Time) {
		return func(t *testing.T, fs *s3tablestest.MemFiler, _ time.Time) {
			data, err := json.Marshal(tableMetadataInternal{Name: "other", Namespace: "ns", Format: FormatIceberg, MetadataLocation: renameLocation("ns/t/metadata/v1.metadata.json")})
			require.NoError(t, err)
			extended := map[string][]byte{ExtendedKeyMetadata: data, ExtendedKeyEntryType: []byte(EntryTypeTable)}
			for key, value := range extra {
				extended[key] = value
			}
			fs.Put(nsPath, "other", extended)
		}
	}
	stage := func(table, location string, own bool) func(t *testing.T, fs *s3tablestest.MemFiler, createdAt time.Time) {
		return func(t *testing.T, fs *s3tablestest.MemFiler, createdAt time.Time) {
			if !own {
				createdAt = createdAt.Add(time.Second)
			}
			content, err := json.Marshal(map[string]any{"location": renameLocation(location), "created_at": createdAt, "expires_at": time.Now().Add(time.Hour)})
			require.NoError(t, err)
			stagedDir := path.Join(GetTableBucketPath(renameTestBucket), StagedTablesDirName)
			fs.Put(GetTableBucketPath(renameTestBucket), StagedTablesDirName, nil)
			fs.Put(stagedDir, "ns", nil)
			fs.Put(path.Join(stagedDir, "ns"), table, nil)
			_, err = fs.Client.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{
				Directory: path.Join(stagedDir, "ns", table), Entry: &filer_pb.Entry{Name: "stage.json", Content: content},
			})
			require.NoError(t, err)
		}
	}
	cases := map[string]struct {
		holder func(t *testing.T, fs *s3tablestest.MemFiler, createdAt time.Time)
		status int
	}{
		"a create":                   {record(map[string][]byte{ExtendedKeyDeleting: []byte(createClaim)}), http.StatusConflict},
		"a delete":                   {record(map[string][]byte{ExtendedKeyDeleting: []byte("delete")}), http.StatusConflict},
		"a move":                     {record(map[string][]byte{ExtendedKeyMoving: []byte("{}")}), http.StatusConflict},
		"a record at rest":           {record(nil), http.StatusOK},
		"a stage":                    {stage("other", "ns/t/data", false), http.StatusConflict},
		"a later stage of the name":  {stage("t", "ns/t", false), http.StatusConflict},
		"the stage it came from":     {stage("t", "ns/t", true), http.StatusOK},
		"a stage at a new directory": {stage("t", "ns/t-2", false), http.StatusOK},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			fs, m := startRenameManager(t)
			var current tableMetadataInternal
			require.NoError(t, json.Unmarshal(fs.Get(nsPath, "t").Extended[ExtendedKeyMetadata], &current))
			tc.holder(t, fs, current.CreatedAt)
			before := fs.Get(nsPath, "t").Extended

			status, resp := runHandler(t, m, fs.Client, "RenameTable", renameTToT2(t, ""))
			require.Equal(t, tc.status, status, "%+v", resp)
			if status == http.StatusOK {
				assert.Empty(t, fs.Get(nsPath, "t").Extended)
				return
			}
			assert.Equal(t, before, fs.Get(nsPath, "t").Extended)
			assert.Nil(t, fs.Get(nsPath, "t2"))
		})
	}
}

// Once the old name is cleared, the files still count for the table there,
// until the rename is published or taken back.
func TestUnfinishedRenameHoldsTheLocationAtTheOldName(t *testing.T) {
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	for _, how := range []brokenWrite{requestLost, callerLeaves} {
		fs, m := startRenameManager(t)
		cleared := false
		fs.OnUpdate = func(dir, name string) {
			source := fs.Get(nsPath, "t")
			if _, ok := source.Extended[ExtendedKeyMetadata]; ok || cleared {
				return
			}
			cleared = true
			roots := map[string][]string{}
			AppendCatalogRecordRoots(roots, renameTestBucket, nsPath, source)
			assert.Equal(t, map[string][]string{path.Join(nsPath, "t2"): {path.Join(nsPath, "t")}}, roots)
		}
		err := renameBreaking(t, m, fs, 4, how)
		require.True(t, cleared)
		if how == requestLost {
			require.Error(t, err)
			assert.Contains(t, mustRoots(t, fs), path.Join(nsPath, "t"))
		} else {
			require.NoError(t, err)
			assert.Equal(t, map[string][]string{path.Join(nsPath, "t2"): {path.Join(nsPath, "t")}}, mustRoots(t, fs))
		}
		assert.NotContains(t, fs.Get(nsPath, "t").Extended, ExtendedKeyMoving)
	}
}
