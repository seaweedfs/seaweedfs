package s3tables

import (
	"net/http"
	"testing"
)

// The bucket reads decide on the metadata, policy, tags and maintenance
// attributes of one bucket entry. These cases pin the answer each read gives
// when the entry is missing or one of its attributes is absent or damaged.
func TestBucketReadAnswers(t *testing.T) {
	const allowAll = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3tables:*","Resource":"*"}]}`
	type answer struct {
		code    int
		errType string
	}
	ok := answer{http.StatusOK, ""}
	internal := answer{http.StatusInternalServerError, ErrCodeInternalError}
	noBucket := answer{http.StatusNotFound, ErrCodeNoSuchBucket}
	noPolicy := answer{http.StatusNotFound, ErrCodeNoSuchPolicy}

	edits := map[string]func(ext map[string][]byte){
		"intact":              func(ext map[string][]byte) {},
		"no metadata":         func(ext map[string][]byte) { delete(ext, ExtendedKeyMetadata) },
		"corrupt metadata":    func(ext map[string][]byte) { ext[ExtendedKeyMetadata] = []byte("{") },
		"corrupt tags":        func(ext map[string][]byte) { ext[ExtendedKeyTags] = []byte("{") },
		"policy":              func(ext map[string][]byte) { ext[ExtendedKeyPolicy] = []byte(allowAll) },
		"corrupt maintenance": func(ext map[string][]byte) { ext[ExtendedKeyMaintenance] = []byte("{") },
		// Tags count only where the policy evaluation reads them.
		"policy, corrupt tags": func(ext map[string][]byte) {
			ext[ExtendedKeyPolicy] = []byte(allowAll)
			ext[ExtendedKeyTags] = []byte("{")
		},
	}
	for _, tc := range []struct {
		operation string
		input     func(arn string) interface{}
		want      map[string]answer
	}{
		{"GetTableBucketPolicy", func(arn string) interface{} { return &GetTableBucketPolicyRequest{TableBucketARN: arn} },
			map[string]answer{"no bucket": noBucket, "intact": noPolicy, "no metadata": noPolicy, "corrupt metadata": internal,
				"corrupt tags": noPolicy, "policy": ok, "corrupt maintenance": noPolicy, "policy, corrupt tags": internal}},
		{"GetTableBucketMaintenanceConfiguration", func(arn string) interface{} {
			return &GetTableBucketMaintenanceConfigurationRequest{TableBucketARN: arn}
		}, map[string]answer{"no bucket": noBucket, "intact": ok, "no metadata": internal, "corrupt metadata": internal,
			"corrupt tags": ok, "policy": ok, "corrupt maintenance": internal, "policy, corrupt tags": internal}},
		{"PutTableBucketMaintenanceConfiguration", func(arn string) interface{} {
			return &PutTableBucketMaintenanceConfigurationRequest{TableBucketARN: arn,
				Type: MaintenanceTypeIcebergUnreferencedFileRemoval, Value: &MaintenanceConfigurationValue{Status: MaintenanceStatusEnabled}}
		}, map[string]answer{"no bucket": noBucket, "intact": ok, "no metadata": internal, "corrupt metadata": internal,
			"corrupt tags": ok, "policy": ok, "corrupt maintenance": internal, "policy, corrupt tags": internal}},
		{"ListTagsForResource", func(arn string) interface{} { return &ListTagsForResourceRequest{ResourceARN: arn} },
			map[string]answer{"no bucket": noBucket, "intact": ok, "no metadata": noBucket, "corrupt metadata": internal,
				"corrupt tags": internal, "policy": ok, "corrupt maintenance": ok, "policy, corrupt tags": internal}},
		{"ListNamespaces", func(arn string) interface{} { return &ListNamespacesRequest{TableBucketARN: arn} },
			map[string]answer{"no bucket": noBucket, "intact": ok, "no metadata": noBucket, "corrupt metadata": internal,
				"corrupt tags": internal, "policy": ok, "corrupt maintenance": ok, "policy, corrupt tags": internal}},
		// An absent bucket lists no tables.
		{"ListTables", func(arn string) interface{} { return &ListTablesRequest{TableBucketARN: arn} },
			map[string]answer{"no bucket": ok, "intact": ok, "no metadata": ok, "corrupt metadata": internal,
				"corrupt tags": internal, "policy": ok, "corrupt maintenance": ok, "policy, corrupt tags": internal}},
	} {
		for state, want := range tc.want {
			t.Run(tc.operation+"/"+state, func(t *testing.T) {
				fs, m := startEmptyBucket(t)
				arn := mustBucketARN(t)
				if state == "no bucket" {
					var err error
					if arn, err = BuildBucketARN(DefaultRegion, DefaultAccountID, "absentbkt"); err != nil {
						t.Fatal(err)
					}
				} else {
					ext := fs.Get(TablesPath, renameTestBucket).Extended
					edits[state](ext)
					fs.Put(TablesPath, renameTestBucket, ext)
				}
				code, resp := runHandler(t, m, fs.Client, tc.operation, tc.input(arn))
				if code != want.code || resp.Type != want.errType {
					t.Errorf("%s = %d %q, want %d %q", tc.operation, code, resp.Type, want.code, want.errType)
				}
			})
		}
	}
}
