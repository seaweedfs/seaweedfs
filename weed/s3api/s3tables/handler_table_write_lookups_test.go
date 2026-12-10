package s3tables

import (
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// A write on a table takes the owner, policy and tags of the table, of its
// bucket and of its namespace from one lookup of each. An entry is read again
// only where a step checks that it did not change since: the compare of the
// write, the claim or conditional removal of a delete, a create's checks of
// its namespace and its new entry. A target that is not there is decided on
// one more lookup of its bucket.
func TestTableWritesLookUpEachEntryOnce(t *testing.T) {
	// Policies make the operations read the tags too.
	const policy = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3tables:*","Resource":"*"}]}`
	arn := mustBucketARN(t)
	tableARN, err := BuildTableARN(DefaultRegion, DefaultAccountID, renameTestBucket, "ns", "t")
	require.NoError(t, err)
	bucket, namespace := renameTestBucket, renameTestBucket+"/ns"
	table := namespace + "/t"
	for _, tc := range []struct {
		name      string
		operation string
		input     interface{}
		want      map[string]int
		// exact also refuses lookups of paths want does not name; a create
		// looks up directories under a generated name.
		exact bool
		code  int // the status; 0 for 200
	}{
		{"DeleteTable", "DeleteTable", &DeleteTableRequest{TableBucketARN: arn, Namespace: []string{"ns"}, Name: "t"},
			map[string]int{bucket: 1, table: 4}, true, 0},
		{"UpdateTable", "UpdateTable", &UpdateTableRequest{TableBucketARN: arn, Namespace: []string{"ns"}, Name: "t",
			MetadataLocation: "s3://" + renameTestBucket + "/ns/t/metadata/v4.metadata.json"},
			map[string]int{bucket: 1, table: 2}, true, 0},
		{"PutTablePolicy", "PutTablePolicy", &PutTablePolicyRequest{TableBucketARN: arn, Namespace: []string{"ns"}, Name: "t", ResourcePolicy: policy},
			map[string]int{bucket: 1, table: 2}, true, 0},
		{"DeleteTablePolicy", "DeleteTablePolicy", &DeleteTablePolicyRequest{TableBucketARN: arn, Namespace: []string{"ns"}, Name: "t"},
			map[string]int{bucket: 1, table: 2}, true, 0},
		{"TagResource, table", "TagResource", &TagResourceRequest{ResourceARN: tableARN, Tags: map[string]string{"k": "v"}},
			map[string]int{bucket: 1, table: 2}, true, 0},
		{"UntagResource, table", "UntagResource", &UntagResourceRequest{ResourceARN: tableARN, TagKeys: []string{"k"}},
			map[string]int{bucket: 1, table: 2}, true, 0},
		{"TagResource, bucket", "TagResource", &TagResourceRequest{ResourceARN: arn, Tags: map[string]string{"k": "v"}},
			map[string]int{bucket: 2}, true, 0},
		{"UntagResource, bucket", "UntagResource", &UntagResourceRequest{ResourceARN: arn, TagKeys: []string{"k"}},
			map[string]int{bucket: 2}, true, 0},
		{"CreateTable", "CreateTable", createTableRequest(t, "ns", "t2"),
			map[string]int{bucket: 1, namespace: 4}, false, 0},
		{"RegisterTable", "RegisterTable", &RegisterTableRequest{TableBucketARN: arn, Namespace: []string{"ns"}, Name: "r",
			MetadataLocation: "s3://" + renameTestBucket + "/ns/r/metadata/v1.metadata.json"},
			map[string]int{bucket: 1, namespace: 4}, false, 0},
		// The table found there is handed back to a caller who may read it,
		// decided on one more lookup of the bucket.
		{"CreateTable, existing", "CreateTable", createTableRequest(t, "ns", "t"),
			map[string]int{bucket: 2, namespace: 2, table: 1}, true, 0},
		{"CreateTable, absent namespace", "CreateTable", createTableRequest(t, "nons", "t2"),
			map[string]int{bucket: 1, renameTestBucket + "/nons": 1}, true, 404},
		{"RenameTable", "RenameTable", renameTToT2(t, ""),
			map[string]int{bucket: 1, namespace: 4}, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, m := startRenameManager(t)
			for _, path := range [][2]string{{TablesPath, bucket}, {GetNamespacePath(renameTestBucket, "ns"), "t"}} {
				ext := fs.Get(path[0], path[1]).Extended
				ext[ExtendedKeyPolicy] = []byte(policy)
				fs.Put(path[0], path[1], ext)
			}

			var mu sync.Mutex
			got := map[string]int{}
			fs.OnLookup = func(dir, name string) {
				mu.Lock()
				got[strings.TrimPrefix(dir+"/"+name, TablesPath+"/")]++
				mu.Unlock()
			}
			wantCode := tc.code
			if wantCode == 0 {
				wantCode = 200
			}
			if code, resp := runHandler(t, m, fs.Client, tc.operation, tc.input); code != wantCode {
				t.Fatalf("%s = %d %+v, want %d", tc.operation, code, resp, wantCode)
			}
			mu.Lock()
			defer mu.Unlock()
			for path, want := range tc.want {
				if got[path] != want {
					t.Errorf("%s looked up %d times, want %d", path, got[path], want)
				}
			}
			if !tc.exact {
				return
			}
			for path, n := range got {
				if _, ok := tc.want[path]; !ok {
					t.Errorf("unexpected lookup of %s (%d times)", path, n)
				}
			}
		})
	}
}
