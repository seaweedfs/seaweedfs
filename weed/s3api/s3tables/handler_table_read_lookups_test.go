package s3tables

import (
	"strings"
	"sync"
	"testing"
)

// The namespace and table reads decide on attributes of the bucket, namespace
// and table entries, each entry returned whole by one lookup, yet fetched each
// attribute with a lookup of its own: up to five lookups of a table and three
// of its bucket. Each entry a read needs is looked up once. A maintenance
// configuration write still reads the table a second time, in the conditional
// write that checks it is the table the request was authorized against.
func TestTableReadsLookUpEachEntryOnce(t *testing.T) {
	const allowAll = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3tables:*","Resource":"*"}]}`
	fs, m := startEmptyBucket(t)
	requireOK(t, m, fs, "CreateNamespace", createNamespaceNsRequest(t))
	requireOK(t, m, fs, "CreateTable", createTableRequest(t, "ns", "t"))
	arn := mustBucketARN(t)
	// Policies on the bucket and the table make every read evaluate both, tags
	// included.
	requireOK(t, m, fs, "PutTableBucketPolicy", &PutTableBucketPolicyRequest{TableBucketARN: arn, ResourcePolicy: allowAll})
	requireOK(t, m, fs, "PutTablePolicy", &PutTablePolicyRequest{TableBucketARN: arn, Namespace: []string{"ns"}, Name: "t",
		ResourcePolicy: allowAll})

	ns := []string{"ns"}
	bucket, namespace, table := renameTestBucket, renameTestBucket+"/ns", renameTestBucket+"/ns/t"
	for _, tc := range []struct {
		operation string
		input     interface{}
		want      map[string]int
	}{
		{"GetNamespace", &GetNamespaceRequest{TableBucketARN: arn, Namespace: ns}, map[string]int{bucket: 1, namespace: 1}},
		{"ListTables", &ListTablesRequest{TableBucketARN: arn, Namespace: ns}, map[string]int{bucket: 1, namespace: 1}},
		{"GetTable", &GetTableRequest{TableBucketARN: arn, Namespace: ns, Name: "t"}, map[string]int{bucket: 1, table: 1}},
		{"GetTablePolicy", &GetTablePolicyRequest{TableBucketARN: arn, Namespace: ns, Name: "t"},
			map[string]int{bucket: 1, table: 1}},
		{"GetTableMaintenanceConfiguration",
			&GetTableMaintenanceConfigurationRequest{TableBucketARN: arn, Namespace: ns, Name: "t"},
			map[string]int{bucket: 1, table: 1}},
		{"GetTableMaintenanceJobStatus", &GetTableMaintenanceJobStatusRequest{TableBucketARN: arn, Namespace: ns, Name: "t"},
			map[string]int{bucket: 1, table: 1}},
		{"PutTableMaintenanceConfiguration", &PutTableMaintenanceConfigurationRequest{TableBucketARN: arn, Namespace: ns,
			Name: "t", Type: MaintenanceTypeIcebergCompaction, Value: &MaintenanceConfigurationValue{Status: MaintenanceStatusEnabled}},
			map[string]int{bucket: 1, table: 2}},
	} {
		t.Run(tc.operation, func(t *testing.T) {
			var mu sync.Mutex
			got := map[string]int{}
			fs.OnLookup = func(dir, name string) {
				mu.Lock()
				got[strings.TrimPrefix(dir+"/"+name, TablesPath+"/")]++
				mu.Unlock()
			}
			defer func() { fs.OnLookup = nil }()
			if code, resp := runHandler(t, m, fs.Client, tc.operation, tc.input); code != 200 {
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
