package s3tables

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// An operation reads its target and then the target's bucket. When both are
// deleted between the two reads, the answer is the one a request sent after the
// delete gets, for a caller who may do the operation and for one who may not.
func TestABucketDeletedDuringARequestReadsAsAnAbsentTarget(t *testing.T) {
	arn, ns := mustBucketARN(t), []string{"ns"}
	bucketPath, nsPath := GetTableBucketPath(renameTestBucket), GetNamespacePath(renameTestBucket, "ns")

	remove := func(fs *s3tablestest.MemFiler) {
		for _, e := range [][2]string{{nsPath, "t"}, {nsPath, "v"}, {bucketPath, "ns"}, {TablesPath, renameTestBucket}} {
			_, err := fs.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{Directory: e[0], Name: e[1], IsRecursive: true})
			require.NoError(t, err)
		}
	}

	for _, tc := range []struct {
		name, operation string
		input           any
		allowed, denied int
	}{
		{"GetNamespace", "GetNamespace", &GetNamespaceRequest{TableBucketARN: arn, Namespace: ns}, http.StatusNotFound, http.StatusNotFound},
		{"UpdateNamespace", "UpdateNamespace", &UpdateNamespaceRequest{TableBucketARN: arn, Namespace: ns, Properties: map[string]string{"k": "v"}}, http.StatusNotFound, http.StatusNotFound},
		{"DeleteNamespace", "DeleteNamespace", &DeleteNamespaceRequest{TableBucketARN: arn, Namespace: ns}, http.StatusNotFound, http.StatusNotFound},
		{"CreateTable", "CreateTable", &CreateTableRequest{TableBucketARN: arn, Namespace: ns, Name: "new", Format: FormatIceberg}, http.StatusNotFound, http.StatusForbidden},
		{"GetTable", "GetTable", getTableRequest(t, "t"), http.StatusNotFound, http.StatusNotFound},
		{"ListTables", "ListTables", &ListTablesRequest{TableBucketARN: arn, Namespace: ns}, http.StatusOK, http.StatusForbidden},
		{"UpdateTable", "UpdateTable", &UpdateTableRequest{TableBucketARN: arn, Namespace: ns, Name: "t", MetadataVersion: 4,
			MetadataLocation: "s3://" + renameTestBucket + "/ns/t/metadata/v4.metadata.json"}, http.StatusNotFound, http.StatusNotFound},
		{"DeleteTable", "DeleteTable", deleteTableRequest(t, "t"), http.StatusNotFound, http.StatusNotFound},
		{"CreateView", "CreateView", createViewRequest(t, "new"), http.StatusNotFound, http.StatusForbidden},
		{"GetView", "GetView", getViewRequest(t, "v"), http.StatusNotFound, http.StatusNotFound},
		{"ListViews", "ListViews", &ListViewsRequest{TableBucketARN: arn, Namespace: ns}, http.StatusOK, http.StatusForbidden},
		{"UpdateView", "UpdateView", &UpdateViewRequest{TableBucketARN: arn, Namespace: ns, Name: "v",
			MetadataLocation: "s3://" + renameTestBucket + "/ns/v/metadata/v2.metadata.json"}, http.StatusNotFound, http.StatusNotFound},
		{"DeleteView", "DeleteView", deleteViewRequest(t, "v", ""), http.StatusNotFound, http.StatusNotFound},
	} {
		for _, caller := range []struct {
			name    string
			trusted bool
			want    int
		}{{"allowed", true, tc.allowed}, {"denied", false, tc.denied}} {
			t.Run(tc.name+", "+caller.name, func(t *testing.T) {
				answer := func(during bool) (int, string) {
					fs, m := startRenameManager(t)
					requireOK(t, m, fs, "CreateView", createViewRequest(t, "v"))
					account, ctx := "admin", assignedCtx()
					if !caller.trusted {
						m.SetTrusted(false)
						m.SetDefaultAllow(false)
						account = "stranger"
						ctx = s3_constants.SetIdentityInContext(ctx, &testIdentity{Name: account, Account: &testIdentityAccount{Id: account}})
					}
					gone := !during
					if gone {
						remove(fs)
					}
					targetRead := false
					fs.OnLookup = func(dir, name string) {
						if dir == TablesPath && name == renameTestBucket && targetRead && !gone {
							gone = true
							remove(fs)
						}
						targetRead = targetRead || dir != TablesPath
					}
					body, err := json.Marshal(tc.input)
					require.NoError(t, err)
					req, err := newManagerRequest(ctx, tc.operation, body, account)
					require.NoError(t, err)
					recorder := httptest.NewRecorder()
					m.handler.HandleRequest(recorder, req, NewManagerClient(fs.Client))
					require.True(t, gone, "the bucket was never read after the target")
					return recorder.Code, recorder.Body.String()
				}

				wantCode, wantBody := answer(false)
				require.Equal(t, caller.want, wantCode, "deleted before the request: %s", wantBody)
				code, body := answer(true)
				assert.Equal(t, wantCode, code, body)
				assert.JSONEq(t, wantBody, body)
			})
		}
	}
}

// CreateTable gives an existing table back to a caller who may read it, which
// takes one more read of the bucket.
func TestCreateTableOfAnExistingTableWhoseBucketIsDeleted(t *testing.T) {
	fs, m := startRenameManager(t)
	input := &CreateTableRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "t", Format: FormatIceberg}
	tableRead := false
	fs.OnLookup = func(dir, name string) {
		if tableRead && dir == TablesPath {
			_, err := fs.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{Directory: dir, Name: name, IsRecursive: true})
			require.NoError(t, err)
		}
		tableRead = tableRead || name == "t"
	}
	status, resp := runHandler(t, m, fs.Client, "CreateTable", input)
	assert.Equal(t, http.StatusNotFound, status, "%+v", resp)
	assert.Equal(t, ErrCodeNoSuchNamespace, resp.Type)
}
