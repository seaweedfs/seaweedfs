package s3tables

import (
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

// afterLookupClient runs then once the first lookup of dir/name has returned,
// so whatever the operation reads next finds the entry changed.
type afterLookupClient struct {
	filer_pb.SeaweedFilerClient
	dir, name string
	then      func()
	done      bool
}

func (c *afterLookupClient) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest, opts ...grpc.CallOption) (*filer_pb.LookupDirectoryEntryResponse, error) {
	resp, err := c.SeaweedFilerClient.LookupDirectoryEntry(ctx, req, opts...)
	if req.Directory == c.dir && req.Name == c.name && !c.done {
		c.done = true
		c.then()
	}
	return resp, err
}

// runViewRequestAs runs operation as an account that owns nothing, so only a
// policy grants it anything, and returns the status and the raw body.
func runViewRequestAs(t *testing.T, m *Manager, client filer_pb.SeaweedFilerClient, operation string, input interface{}) (int, []byte) {
	t.Helper()
	body, err := json.Marshal(input)
	require.NoError(t, err)
	identity := &testIdentity{Name: "reader", Account: &testIdentityAccount{Id: "reader"}}
	req, err := newManagerRequest(s3_constants.SetIdentityInContext(assignedCtx(), identity), operation, body, "reader")
	require.NoError(t, err)
	recorder := httptest.NewRecorder()
	m.handler.HandleRequest(recorder, req, NewManagerClient(client))
	return recorder.Code, recorder.Body.Bytes()
}

// A view operation decides on the owner and policy of the view or namespace
// record it read. When the record is deleted, or deleted and created again,
// between that read and the rest of the operation, the answer still comes from
// the record read: its metadata is never returned under another record's
// policy, a caller it allows is not refused by a record it never saw, and the
// operation does not fail because the record is gone.
func TestViewOperationsAnswerFromTheRecordTheyRead(t *testing.T) {
	const allowAll = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3tables:*","Resource":"*"}]}`
	const allowAllAgain = `{"Version":"2012-10-17","Statement":[{"Sid":"again","Effect":"Allow","Principal":"*","Action":"s3tables:*","Resource":"*"}]}`
	const firstLocation = "s3://" + renameTestBucket + "/ns/v/metadata/v1.metadata.json"
	viewDir, namespaceDir := GetNamespacePath(renameTestBucket, "ns"), GetTableBucketPath(renameTestBucket)

	withPolicy := func(ext map[string][]byte, policy string) {
		delete(ext, ExtendedKeyPolicy)
		if policy != "" {
			ext[ExtendedKeyPolicy] = []byte(policy)
		}
	}
	// recreate replaces the record at dir/name with another one: a later
	// creation time, for a view another metadata location and version token,
	// and the given policy.
	recreate := func(fs *s3tablestest.MemFiler, dir, name, policy string) {
		ext := maps.Clone(fs.Get(dir, name).Extended)
		if dir == viewDir {
			var metadata tableMetadataInternal
			require.NoError(t, json.Unmarshal(ext[ExtendedKeyMetadata], &metadata))
			metadata.CreatedAt = metadata.CreatedAt.Add(time.Hour)
			metadata.MetadataLocation = "s3://" + renameTestBucket + "/ns/v/metadata/v9.metadata.json"
			metadata.VersionToken = "recreated"
			data, err := json.Marshal(metadata)
			require.NoError(t, err)
			ext[ExtendedKeyMetadata] = data
		} else {
			var metadata namespaceMetadata
			require.NoError(t, json.Unmarshal(ext[ExtendedKeyMetadata], &metadata))
			metadata.CreatedAt = metadata.CreatedAt.Add(time.Hour)
			data, err := json.Marshal(metadata)
			require.NoError(t, err)
			ext[ExtendedKeyMetadata] = data
		}
		withPolicy(ext, policy)
		fs.Put(dir, name, ext)
	}
	remove := func(fs *s3tablestest.MemFiler, dir, name string) {
		_, err := fs.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{Directory: dir, Name: name, IsRecursive: true})
		require.NoError(t, err)
	}
	getView := func(*s3tablestest.MemFiler) interface{} {
		return &GetViewRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "v"}
	}
	listViews := func(*s3tablestest.MemFiler) interface{} {
		return &ListViewsRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}}
	}
	deleteView := func(fs *s3tablestest.MemFiler) interface{} {
		return deleteViewRequest(t, "v", versionTokenOf(t, fs, "v"))
	}
	// setPolicy changes the policy of the record in place, leaving its
	// metadata and version token as they are.
	setPolicy := func(policy string) func(*s3tablestest.MemFiler, string, string) {
		return func(fs *s3tablestest.MemFiler, dir, name string) {
			ext := maps.Clone(fs.Get(dir, name).Extended)
			withPolicy(ext, policy)
			fs.Put(dir, name, ext)
		}
	}

	for _, tc := range []struct {
		name      string
		operation string
		input     func(*s3tablestest.MemFiler) interface{}
		// dir/entry is the entry read first; it starts with firstPolicy and
		// change runs right after that read.
		dir, entry  string
		firstPolicy string
		change      func(fs *s3tablestest.MemFiler, dir, name string)
		wantCode    int
		wantType    string
	}{
		{"GetView, view deleted", "GetView", getView, viewDir, "v", allowAll,
			remove, http.StatusOK, ""},
		{"GetView, denied by the first record, allowed by the next", "GetView", getView, viewDir, "v", "",
			func(fs *s3tablestest.MemFiler, dir, name string) { recreate(fs, dir, name, allowAll) },
			http.StatusNotFound, ErrCodeNoSuchView},
		{"GetView, allowed by the first record, denied by the next", "GetView", getView, viewDir, "v", allowAll,
			func(fs *s3tablestest.MemFiler, dir, name string) { recreate(fs, dir, name, "") },
			http.StatusOK, ""},
		{"DeleteView, view deleted", "DeleteView", deleteView, viewDir, "v", allowAll, remove,
			http.StatusNotFound, ErrCodeNoSuchView},
		// The delete claims the view only while it holds the policy it was
		// authorized under, so a policy changed or revoked since its read sends
		// it back and the view stays.
		{"DeleteView, policy changed", "DeleteView", deleteView, viewDir, "v", allowAll, setPolicy(allowAllAgain),
			http.StatusConflict, ErrCodeConflict},
		{"DeleteView, policy revoked", "DeleteView", deleteView, viewDir, "v", allowAll, setPolicy(""),
			http.StatusConflict, ErrCodeConflict},
		// The update writes only if the view still holds the policy it was
		// authorized under, so a policy set since its read sends it back.
		{"UpdateView, policy changed", "UpdateView", func(fs *s3tablestest.MemFiler) interface{} {
			return &UpdateViewRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "v",
				VersionToken: versionTokenOf(t, fs, "v"), MetadataLocation: "s3://" + renameTestBucket + "/ns/v/metadata/v2.metadata.json"}
		}, viewDir, "v", allowAll, setPolicy(allowAllAgain), http.StatusConflict, ErrCodeConflict},
		{"ListViews, denied by the first namespace, allowed by the next", "ListViews", listViews, namespaceDir, "ns", "",
			func(fs *s3tablestest.MemFiler, dir, name string) { recreate(fs, dir, name, allowAll) },
			http.StatusForbidden, ErrCodeAccessDenied},
		{"ListViews, allowed by the first namespace, denied by the next", "ListViews", listViews, namespaceDir, "ns", allowAll,
			func(fs *s3tablestest.MemFiler, dir, name string) { recreate(fs, dir, name, "") },
			http.StatusOK, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, m := startEmptyBucket(t)
			requireOK(t, m, fs, "CreateNamespace", createNamespaceNsRequest(t))
			requireOK(t, m, fs, "CreateView", createViewRequest(t, "v"))
			m.SetTrusted(false)
			m.SetDefaultAllow(false)
			if tc.firstPolicy != "" {
				ext := fs.Get(tc.dir, tc.entry).Extended
				ext[ExtendedKeyPolicy] = []byte(tc.firstPolicy)
				fs.Put(tc.dir, tc.entry, ext)
			}
			input := tc.input(fs)
			client := &afterLookupClient{SeaweedFilerClient: fs.Client, dir: tc.dir, name: tc.entry,
				then: func() { tc.change(fs, tc.dir, tc.entry) }}

			code, body := runViewRequestAs(t, m, client, tc.operation, input)
			var errResp S3TablesError
			if code != http.StatusOK {
				require.NoError(t, json.Unmarshal(body, &errResp), "%s", body)
			}
			if code != tc.wantCode || errResp.Type != tc.wantType {
				t.Fatalf("%s = %d %q %q, want %d %q", tc.operation, code, errResp.Type, errResp.Message, tc.wantCode, tc.wantType)
			}
			if tc.operation == "GetView" && code == http.StatusOK {
				var view GetViewResponse
				require.NoError(t, json.Unmarshal(body, &view))
				require.Equal(t, firstLocation, view.MetadataLocation, "the view returned is the record read")
			}
			if code == http.StatusConflict {
				require.NotNil(t, fs.Get(tc.dir, tc.entry), "a write sent back leaves the record in place")
			}
		})
	}
}

// A create that finds its table already there hands the table back only to a
// caller the table's own policy lets read it. When the table is deleted and
// created again between the create's read of it and that check, the check uses
// the policy of the record read: the caller is not handed a record it may not
// read, nor refused one it may.
func TestCreateTableAnswersFromTheTableItRead(t *testing.T) {
	// The bucket lets anyone create tables but not read them, so only the
	// table's policy decides whether the existing table is handed back.
	const createOnly = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3tables:CreateTable","Resource":"*"}]}`
	const readOnly = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3tables:GetTable","Resource":"*"}]}`
	tableDir := GetNamespacePath(renameTestBucket, "ns")
	withPolicy := func(ext map[string][]byte, policy string) {
		delete(ext, ExtendedKeyPolicy)
		if policy != "" {
			ext[ExtendedKeyPolicy] = []byte(policy)
		}
	}

	for _, tc := range []struct {
		name              string
		firstPolicy, next string
		wantCode          int
		wantType          string
	}{
		{"denied by the first record, allowed by the next", "", readOnly, http.StatusConflict, ErrCodeTableAlreadyExists},
		{"allowed by the first record, denied by the next", readOnly, "", http.StatusOK, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, m := startEmptyBucket(t)
			requireOK(t, m, fs, "CreateNamespace", createNamespaceNsRequest(t))
			requireOK(t, m, fs, "CreateTable", createTableRequest(t, "ns", "t"))
			requireOK(t, m, fs, "PutTableBucketPolicy", &PutTableBucketPolicyRequest{TableBucketARN: mustBucketARN(t),
				ResourcePolicy: createOnly})
			m.SetTrusted(false)
			m.SetDefaultAllow(false)
			ext := fs.Get(tableDir, "t").Extended
			withPolicy(ext, tc.firstPolicy)
			fs.Put(tableDir, "t", ext)
			var first tableMetadataInternal
			require.NoError(t, json.Unmarshal(ext[ExtendedKeyMetadata], &first))

			// The table is replaced by another one, with a later creation
			// time, another version token and the next policy.
			client := &afterLookupClient{SeaweedFilerClient: fs.Client, dir: tableDir, name: "t", then: func() {
				next := maps.Clone(fs.Get(tableDir, "t").Extended)
				metadata := first
				metadata.CreatedAt = metadata.CreatedAt.Add(time.Hour)
				metadata.VersionToken = "recreated"
				data, err := json.Marshal(metadata)
				require.NoError(t, err)
				next[ExtendedKeyMetadata] = data
				withPolicy(next, tc.next)
				fs.Put(tableDir, "t", next)
			}}

			code, body := runViewRequestAs(t, m, client, "CreateTable", createTableRequest(t, "ns", "t"))
			var errResp S3TablesError
			if code != http.StatusOK {
				require.NoError(t, json.Unmarshal(body, &errResp), "%s", body)
			}
			if code != tc.wantCode || errResp.Type != tc.wantType {
				t.Fatalf("CreateTable = %d %q %q, want %d %q", code, errResp.Type, errResp.Message, tc.wantCode, tc.wantType)
			}
			if code == http.StatusOK {
				var created CreateTableResponse
				require.NoError(t, json.Unmarshal(body, &created))
				require.Equal(t, first.VersionToken, created.VersionToken, "the table handed back is the record read")
			}
		})
	}
}
