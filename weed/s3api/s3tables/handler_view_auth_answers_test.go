package s3tables

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/stretchr/testify/require"
)

// runAdminRequest is runHandler returning the response body too.
func runAdminRequest(t *testing.T, m *Manager, client filer_pb.SeaweedFilerClient, operation string, input interface{}) (int, S3TablesError, []byte) {
	t.Helper()
	body, err := json.Marshal(input)
	require.NoError(t, err)
	req, err := newManagerRequest(assignedCtx(), operation, body, "admin")
	require.NoError(t, err)
	recorder := httptest.NewRecorder()
	m.handler.HandleRequest(recorder, req, NewManagerClient(client))
	var response S3TablesError
	if recorder.Code != http.StatusOK {
		require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response), "%s", recorder.Body.String())
	}
	return recorder.Code, response, recorder.Body.Bytes()
}

// The view operations, and a create that finds its table already there, decide
// on the metadata, policy and tags of the bucket and of the view, namespace or
// table entry they act on. These cases pin the answer each gives when an entry
// is missing or one of its attributes is absent or damaged and, where two
// attributes are damaged, which of them it reports.
func TestViewAuthAnswers(t *testing.T) {
	const allowAll = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3tables:*","Resource":"*"}]}`
	// Two kinds of damage the decoder words differently, so a case with one of
	// each shows which attribute was decoded first.
	const truncated, notObject = "{", `"x"`
	const truncatedMsg, notObjectMsg = "unexpected end of JSON input", "cannot unmarshal string"

	type change struct {
		dir, name string
		edit      func(ext map[string][]byte)
	}
	onBucket := func(edit func(map[string][]byte)) change { return change{TablesPath, renameTestBucket, edit} }
	onNamespace := func(edit func(map[string][]byte)) change {
		return change{GetTableBucketPath(renameTestBucket), "ns", edit}
	}
	onView := func(edit func(map[string][]byte)) change {
		return change{GetNamespacePath(renameTestBucket, "ns"), "v", edit}
	}
	onTable := func(edit func(map[string][]byte)) change {
		return change{GetNamespacePath(renameTestBucket, "ns"), "t", edit}
	}
	set := func(key, value string) func(map[string][]byte) {
		return func(ext map[string][]byte) { ext[key] = []byte(value) }
	}
	drop := func(key string) func(map[string][]byte) {
		return func(ext map[string][]byte) { delete(ext, key) }
	}
	states := map[string][]change{
		"intact":                  nil,
		"no bucket metadata":      {onBucket(drop(ExtendedKeyMetadata))},
		"corrupt bucket metadata": {onBucket(set(ExtendedKeyMetadata, truncated))},
		"corrupt bucket tags":     {onBucket(set(ExtendedKeyTags, truncated))},
		"corrupt bucket metadata and tags": {
			onBucket(set(ExtendedKeyMetadata, truncated)), onBucket(set(ExtendedKeyTags, notObject))},
		"no namespace metadata":      {onNamespace(drop(ExtendedKeyMetadata))},
		"corrupt namespace metadata": {onNamespace(set(ExtendedKeyMetadata, truncated))},
		"unfinished namespace":       {onNamespace(set(ExtendedKeyDeleting, createClaim))},
		"namespace policy":           {onNamespace(set(ExtendedKeyPolicy, allowAll))},
		"corrupt namespace metadata and bucket tags": {
			onNamespace(set(ExtendedKeyMetadata, notObject)), onBucket(set(ExtendedKeyTags, truncated))},
		"no view metadata":      {onView(drop(ExtendedKeyMetadata))},
		"corrupt view metadata": {onView(set(ExtendedKeyMetadata, notObject))},
		"view policy":           {onView(set(ExtendedKeyPolicy, allowAll))},
		"corrupt view metadata and bucket tags": {
			onView(set(ExtendedKeyMetadata, notObject)), onBucket(set(ExtendedKeyTags, truncated))},
		"corrupt table tags": {onTable(set(ExtendedKeyTags, notObject))},
		"table policy":       {onTable(set(ExtendedKeyPolicy, allowAll))},
		"corrupt table and bucket tags": {
			onTable(set(ExtendedKeyTags, notObject)), onBucket(set(ExtendedKeyTags, truncated))},
		// The request names an entry that does not exist.
		"no bucket":    nil,
		"no namespace": nil,
		"no view":      nil,
	}

	type answer struct {
		code    int
		errType string
		message string
	}
	ok := answer{http.StatusOK, "", ""}
	internal := func(message string) answer {
		return answer{http.StatusInternalServerError, ErrCodeInternalError, message}
	}
	noNamespace := answer{http.StatusNotFound, ErrCodeNoSuchNamespace, ""}
	noView := answer{http.StatusNotFound, ErrCodeNoSuchView, ""}
	with := func(base, extra map[string]answer) map[string]answer {
		merged := map[string]answer{}
		for k, v := range base {
			merged[k] = v
		}
		for k, v := range extra {
			merged[k] = v
		}
		return merged
	}
	// Every operation here authorizes against the same bucket attributes.
	bucket := map[string]answer{"intact": ok, "no bucket metadata": ok,
		"corrupt bucket metadata":          internal("failed to unmarshal bucket metadata"),
		"corrupt bucket tags":              internal("failed to unmarshal tags"),
		"corrupt bucket metadata and tags": internal("failed to unmarshal bucket metadata")}
	// Update and delete read the view the same way.
	viewWrite := with(bucket, map[string]answer{"no bucket": noView, "no view": noView, "no view metadata": noView,
		"corrupt view metadata": internal(notObjectMsg), "view policy": ok,
		"corrupt view metadata and bucket tags": internal(notObjectMsg)})

	type target struct{ bucket, arn, namespace, name, token string }
	// Where ListViews answers 200, it lists nothing in these states and the
	// view v in every other.
	listsNothing := map[string]bool{"no bucket": true, "no namespace": true, "no namespace metadata": true}
	for _, tc := range []struct {
		operation string
		input     func(target) interface{}
		want      map[string]answer
	}{
		{"GetView", func(r target) interface{} {
			return &GetViewRequest{TableBucketARN: r.arn, Namespace: []string{r.namespace}, Name: r.name}
		}, with(bucket, map[string]answer{"no bucket": noView, "no view": noView, "no view metadata": noView,
			"corrupt view metadata": internal("failed to get view: json: " + notObjectMsg), "view policy": ok,
			"corrupt view metadata and bucket tags": internal("failed to get view: json: " + notObjectMsg)})},
		// An absent bucket or namespace lists no views, nor does a directory
		// without namespace metadata, which is not a namespace. A namespace its
		// create has not finished still has its views listed.
		{"ListViews", func(r target) interface{} {
			return &ListViewsRequest{TableBucketARN: r.arn, Namespace: []string{r.namespace}}
		}, with(bucket, map[string]answer{"no bucket": ok, "no namespace": ok, "no namespace metadata": ok,
			"unfinished namespace": ok, "corrupt namespace metadata": internal("failed to list views: " + truncatedMsg),
			"namespace policy": ok, "corrupt namespace metadata and bucket tags": internal(notObjectMsg)})},
		{"CreateView", func(r target) interface{} {
			return &CreateViewRequest{TableBucketARN: r.arn, Namespace: []string{r.namespace}, Name: "v2",
				MetadataLocation: "s3://" + r.bucket + "/" + r.namespace + "/v2/metadata/v1.metadata.json"}
		}, with(bucket, map[string]answer{"no bucket": noNamespace, "no namespace": noNamespace,
			"no namespace metadata": noNamespace, "unfinished namespace": noNamespace,
			"corrupt namespace metadata":                 internal("failed to check namespace: failed to unmarshal namespace metadata: " + truncatedMsg),
			"namespace policy":                           ok,
			"corrupt namespace metadata and bucket tags": internal("failed to fetch policies: failed to unmarshal tags: " + truncatedMsg)})},
		{"UpdateView", func(r target) interface{} {
			return &UpdateViewRequest{TableBucketARN: r.arn, Namespace: []string{r.namespace}, Name: r.name,
				VersionToken: r.token, MetadataLocation: "s3://" + r.bucket + "/" + r.namespace + "/" + r.name + "/metadata/v2.metadata.json"}
		}, viewWrite},
		{"DeleteView", func(r target) interface{} {
			return &DeleteViewRequest{TableBucketARN: r.arn, Namespace: []string{r.namespace}, Name: r.name, VersionToken: r.token}
		}, with(viewWrite, map[string]answer{"corrupt view metadata": internal("failed to check view: json: " + notObjectMsg),
			"corrupt view metadata and bucket tags": internal("failed to check view: json: " + notObjectMsg)})},
		// The table is already there, so the create answers with it when the
		// caller may read it. The create authorizes against the bucket before
		// it looks at the table, so damaged bucket tags fail it first.
		{"CreateTable", func(r target) interface{} {
			req := createTableRequest(t, r.namespace, "t")
			req.TableBucketARN = r.arn
			return req
		}, with(bucket, map[string]answer{"no bucket": noNamespace, "corrupt table tags": internal("failed to check table"),
			"table policy": ok, "corrupt table and bucket tags": internal("failed to unmarshal tags")})},
	} {
		for state, want := range tc.want {
			t.Run(tc.operation+"/"+state, func(t *testing.T) {
				changes, known := states[state]
				if !known {
					t.Fatalf("unknown state %q", state)
				}
				fs, m := startEmptyBucket(t)
				requireOK(t, m, fs, "CreateNamespace", createNamespaceNsRequest(t))
				requireOK(t, m, fs, "CreateTable", createTableRequest(t, "ns", "t"))
				requireOK(t, m, fs, "CreateView", createViewRequest(t, "v"))
				// A bucket policy makes the operations evaluate the tags.
				requireOK(t, m, fs, "PutTableBucketPolicy", &PutTableBucketPolicyRequest{TableBucketARN: mustBucketARN(t),
					ResourcePolicy: allowAll})
				r := target{bucket: renameTestBucket, arn: mustBucketARN(t), namespace: "ns", name: "v",
					token: versionTokenOf(t, fs, "v")}
				for _, c := range changes {
					ext := fs.Get(c.dir, c.name).Extended
					c.edit(ext)
					fs.Put(c.dir, c.name, ext)
				}
				switch state {
				case "no bucket":
					var err error
					r.bucket = "absentbkt"
					if r.arn, err = BuildBucketARN(DefaultRegion, DefaultAccountID, r.bucket); err != nil {
						t.Fatal(err)
					}
				case "no namespace":
					r.namespace = "absentns"
				case "no view":
					r.name = "absent"
				}

				code, resp, body := runAdminRequest(t, m, fs.Client, tc.operation, tc.input(r))
				if code != want.code || resp.Type != want.errType || !strings.Contains(resp.Message, want.message) {
					t.Errorf("%s = %d %q %q, want %d %q containing %q", tc.operation, code, resp.Type, resp.Message,
						want.code, want.errType, want.message)
				}
				if tc.operation == "ListViews" && code == http.StatusOK {
					var listed ListViewsResponse
					require.NoError(t, json.Unmarshal(body, &listed))
					names := []string{}
					for _, view := range listed.Views {
						names = append(names, view.Name)
					}
					wantNames := []string{"v"}
					if listsNothing[state] {
						wantNames = []string{}
					}
					require.Equal(t, wantNames, names, "views listed")
				}
			})
		}
	}
}
