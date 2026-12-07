package s3tables

import (
	"strings"
	"sync"
	"testing"
)

// The bucket reads decide on the metadata, policy, tags and maintenance
// attributes of the bucket entry, all returned by one lookup, yet fetched each
// attribute with a lookup of its own: up to four lookups of the bucket, and
// five of a table whose tags are listed. Each entry a read needs is looked up
// once. A maintenance configuration write still reads the bucket a second
// time, in the conditional write that checks it is the bucket the request was
// authorized against.
func TestBucketReadsLookUpEachEntryOnce(t *testing.T) {
	fs, m := startEmptyBucket(t)
	requireOK(t, m, fs, "CreateNamespace", createNamespaceNsRequest(t))
	requireOK(t, m, fs, "CreateTable", createTableRequest(t, "ns", "t"))
	// A bucket policy makes the reads that need the tags only under one
	// read them too.
	requireOK(t, m, fs, "PutTableBucketPolicy", &PutTableBucketPolicyRequest{TableBucketARN: mustBucketARN(t),
		ResourcePolicy: `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3tables:*","Resource":"*"}]}`})

	arn := mustBucketARN(t)
	tableARN, err := BuildTableARN(DefaultRegion, DefaultAccountID, renameTestBucket, "ns", "t")
	if err != nil {
		t.Fatal(err)
	}
	bucket, table := renameTestBucket, renameTestBucket+"/ns/t"
	for _, tc := range []struct {
		name      string
		operation string
		input     interface{}
		want      map[string]int
	}{
		{"GetTableBucketPolicy", "GetTableBucketPolicy", &GetTableBucketPolicyRequest{TableBucketARN: arn}, map[string]int{bucket: 1}},
		{"GetTableBucketMaintenanceConfiguration", "GetTableBucketMaintenanceConfiguration",
			&GetTableBucketMaintenanceConfigurationRequest{TableBucketARN: arn}, map[string]int{bucket: 1}},
		{"ListTagsForResource bucket", "ListTagsForResource", &ListTagsForResourceRequest{ResourceARN: arn}, map[string]int{bucket: 1}},
		{"ListTagsForResource table", "ListTagsForResource", &ListTagsForResourceRequest{ResourceARN: tableARN}, map[string]int{bucket: 1, table: 1}},
		{"ListNamespaces", "ListNamespaces", &ListNamespacesRequest{TableBucketARN: arn}, map[string]int{bucket: 1}},
		{"ListTables all namespaces", "ListTables", &ListTablesRequest{TableBucketARN: arn}, map[string]int{bucket: 1}},
		{"PutTableBucketMaintenanceConfiguration", "PutTableBucketMaintenanceConfiguration",
			&PutTableBucketMaintenanceConfigurationRequest{TableBucketARN: arn, Type: MaintenanceTypeIcebergUnreferencedFileRemoval,
				Value: &MaintenanceConfigurationValue{Status: MaintenanceStatusEnabled}}, map[string]int{bucket: 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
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
