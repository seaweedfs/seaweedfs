package s3tables

import (
	"strings"
	"sync"
	"testing"
)

// A view operation authorizes against the owner and policy of the view or
// namespace it read and the metadata, policy and tags of the bucket, all
// returned by one lookup of each entry. The entries are read again only where
// a step checks that nothing changed since: the namespace before and after a
// create claims its name, the view in the conditional write of an update, and
// the view before a delete claims it. A create that finds its table already
// there reads that table once to decide whether the caller may have it back.
func TestViewAuthLooksUpEachEntryOnce(t *testing.T) {
	fs, m := startEmptyBucket(t)
	requireOK(t, m, fs, "CreateNamespace", createNamespaceNsRequest(t))
	requireOK(t, m, fs, "CreateTable", createTableRequest(t, "ns", "t"))
	requireOK(t, m, fs, "CreateView", createViewRequest(t, "v"))
	requireOK(t, m, fs, "CreateView", createViewRequest(t, "d"))
	// A bucket policy makes the operations read the bucket tags too.
	requireOK(t, m, fs, "PutTableBucketPolicy", &PutTableBucketPolicyRequest{TableBucketARN: mustBucketARN(t),
		ResourcePolicy: `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3tables:*","Resource":"*"}]}`})

	arn := mustBucketARN(t)
	bucket, namespace := renameTestBucket, renameTestBucket+"/ns"
	for _, tc := range []struct {
		name      string
		operation string
		input     func() interface{}
		want      map[string]int
	}{
		{"GetView", "GetView", func() interface{} {
			return &GetViewRequest{TableBucketARN: arn, Namespace: []string{"ns"}, Name: "v"}
		}, map[string]int{bucket: 1, namespace + "/v": 1}},
		{"ListViews", "ListViews", func() interface{} {
			return &ListViewsRequest{TableBucketARN: arn, Namespace: []string{"ns"}}
		}, map[string]int{bucket: 1, namespace: 1}},
		{"CreateView", "CreateView", func() interface{} { return createViewRequest(t, "v2") },
			map[string]int{bucket: 1, namespace: 4, namespace + "/v2": 4}},
		{"UpdateView", "UpdateView", func() interface{} {
			return &UpdateViewRequest{TableBucketARN: arn, Namespace: []string{"ns"}, Name: "v",
				VersionToken:     versionTokenOf(t, fs, "v"),
				MetadataLocation: "s3://" + renameTestBucket + "/ns/v/metadata/v2.metadata.json"}
		}, map[string]int{bucket: 1, namespace + "/v": 2}},
		{"DeleteView", "DeleteView", func() interface{} { return deleteViewRequest(t, "d", versionTokenOf(t, fs, "d")) },
			map[string]int{bucket: 1, namespace + "/d": 4, namespace + "/d/metadata": 1}},
		// The create's own authorization reads the bucket and the namespace
		// once each, before the bucket's read for the table found there.
		{"CreateTable existing", "CreateTable", func() interface{} { return createTableRequest(t, "ns", "t") },
			map[string]int{bucket: 2, namespace: 2, namespace + "/t": 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := tc.input()
			var mu sync.Mutex
			got := map[string]int{}
			fs.OnLookup = func(dir, name string) {
				mu.Lock()
				got[strings.TrimPrefix(dir+"/"+name, TablesPath+"/")]++
				mu.Unlock()
			}
			defer func() { fs.OnLookup = nil }()
			if code, resp := runHandler(t, m, fs.Client, tc.operation, input); code != 200 {
				t.Fatalf("%s = %d %+v", tc.operation, code, resp)
			}
			mu.Lock()
			defer mu.Unlock()
			for path, want := range tc.want {
				if got[path] != want {
					t.Errorf("%s looked up %d times, want %d", path, got[path], want)
				}
			}
			for path, n := range got {
				if _, ok := tc.want[path]; !ok {
					t.Errorf("unexpected lookup of %s (%d times)", path, n)
				}
			}
		})
	}
}
