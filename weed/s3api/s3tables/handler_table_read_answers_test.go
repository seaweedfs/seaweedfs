package s3tables

import (
	"net/http"
	"strings"
	"testing"
)

// The namespace and table reads decide on the metadata, policy, tags and
// maintenance attributes of the bucket, namespace and table entries. These
// cases pin the answer each read gives when an entry is missing or one of its
// attributes is absent or damaged and, where two attributes are damaged, which
// of them the read reports.
func TestTableReadAnswers(t *testing.T) {
	const allowAll = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3tables:*","Resource":"*"}]}`
	// Two kinds of damage the decoder words differently, so a case with one of
	// each shows which attribute the read decoded first.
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
		"intact":                     nil,
		"no bucket metadata":         {onBucket(drop(ExtendedKeyMetadata))},
		"corrupt bucket metadata":    {onBucket(set(ExtendedKeyMetadata, truncated))},
		"corrupt bucket tags":        {onBucket(set(ExtendedKeyTags, truncated))},
		"corrupt bucket maintenance": {onBucket(set(ExtendedKeyMaintenance, truncated))},
		"corrupt bucket metadata and tags": {
			onBucket(set(ExtendedKeyMetadata, truncated)), onBucket(set(ExtendedKeyTags, notObject))},
		"no namespace metadata":      {onNamespace(drop(ExtendedKeyMetadata))},
		"corrupt namespace metadata": {onNamespace(set(ExtendedKeyMetadata, truncated))},
		"unfinished namespace":       {onNamespace(set(ExtendedKeyDeleting, createClaim))},
		"no namespace metadata, corrupt bucket tags": {
			onNamespace(drop(ExtendedKeyMetadata)), onBucket(set(ExtendedKeyTags, truncated))},
		"no table metadata":         {onTable(drop(ExtendedKeyMetadata))},
		"corrupt table metadata":    {onTable(set(ExtendedKeyMetadata, notObject))},
		"corrupt table tags":        {onTable(set(ExtendedKeyTags, notObject))},
		"corrupt table maintenance": {onTable(set(ExtendedKeyMaintenance, notObject))},
		"corrupt table status":      {onTable(set(ExtendedKeyMaintenanceStatus, notObject))},
		"table policy":              {onTable(set(ExtendedKeyPolicy, allowAll))},
		"table policy, corrupt bucket tags": {
			onTable(set(ExtendedKeyPolicy, allowAll)), onBucket(set(ExtendedKeyTags, truncated))},
		"corrupt bucket metadata and table tags": {
			onBucket(set(ExtendedKeyMetadata, truncated)), onTable(set(ExtendedKeyTags, notObject))},
		"corrupt table and bucket tags": {
			onTable(set(ExtendedKeyTags, notObject)), onBucket(set(ExtendedKeyTags, truncated))},
		"table policy, corrupt table and bucket tags": {
			onTable(set(ExtendedKeyPolicy, allowAll)), onTable(set(ExtendedKeyTags, notObject)),
			onBucket(set(ExtendedKeyTags, truncated))},
		"corrupt bucket and table maintenance": {
			onBucket(set(ExtendedKeyMaintenance, truncated)), onTable(set(ExtendedKeyMaintenance, notObject))},
		"corrupt table maintenance and status": {
			onTable(set(ExtendedKeyMaintenance, notObject)), onTable(set(ExtendedKeyMaintenanceStatus, truncated))},
		// The request names an entry that does not exist.
		"no bucket":    nil,
		"no namespace": nil,
		"no table":     nil,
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
	noTable := answer{http.StatusNotFound, ErrCodeNoSuchTable, ""}
	noPolicy := answer{http.StatusNotFound, ErrCodeNoSuchPolicy, ""}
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
	// The maintenance operations share their authorization.
	maintenance := map[string]answer{"no bucket": noTable, "no table": noTable, "intact": ok,
		"no bucket metadata": ok, "corrupt bucket metadata": ok, "corrupt bucket tags": internal(truncatedMsg),
		"no table metadata": noTable, "corrupt table metadata": internal("failed to unmarshal table metadata"),
		"corrupt table tags": internal(notObjectMsg), "table policy": ok,
		"corrupt table and bucket tags": internal(truncatedMsg)}

	type target struct{ arn, namespace, name string }
	for _, tc := range []struct {
		operation string
		input     func(target) interface{}
		want      map[string]answer
	}{
		{"GetNamespace", func(r target) interface{} {
			return &GetNamespaceRequest{TableBucketARN: r.arn, Namespace: []string{r.namespace}}
		}, map[string]answer{"no bucket": noNamespace, "no namespace": noNamespace, "intact": ok,
			"no bucket metadata": ok, "corrupt bucket metadata": ok, "corrupt bucket tags": internal(truncatedMsg),
			"corrupt bucket maintenance": ok, "no namespace metadata": noNamespace,
			"corrupt namespace metadata": internal(truncatedMsg), "unfinished namespace": noNamespace,
			"no namespace metadata, corrupt bucket tags": noNamespace}},
		// An absent bucket or namespace lists no tables.
		{"ListTables", func(r target) interface{} {
			return &ListTablesRequest{TableBucketARN: r.arn, Namespace: []string{r.namespace}}
		}, map[string]answer{"no bucket": ok, "no namespace": ok, "intact": ok, "no bucket metadata": ok,
			"corrupt bucket metadata": internal("failed to unmarshal bucket metadata"),
			"corrupt bucket tags":     internal("failed to read bucket tags"), "corrupt bucket maintenance": ok,
			"corrupt bucket metadata and tags": internal("failed to unmarshal bucket metadata"),
			"no namespace metadata":            ok, "corrupt namespace metadata": internal(truncatedMsg),
			"no namespace metadata, corrupt bucket tags": internal("failed to read bucket tags")}},
		{"GetTable", func(r target) interface{} {
			return &GetTableRequest{TableBucketARN: r.arn, Namespace: []string{r.namespace}, Name: r.name}
		}, map[string]answer{"no bucket": noTable, "no table": noTable, "intact": ok, "no bucket metadata": ok,
			"corrupt bucket metadata": internal("failed to unmarshal bucket metadata"),
			"corrupt bucket tags":     internal(truncatedMsg), "corrupt bucket maintenance": ok,
			"no table metadata": noTable, "corrupt table metadata": internal("failed to unmarshal table metadata"),
			"corrupt table tags": internal(notObjectMsg), "corrupt table maintenance": ok,
			"corrupt table status": ok, "table policy": ok,
			"corrupt bucket metadata and table tags": internal("failed to unmarshal bucket metadata"),
			"corrupt table and bucket tags":          internal(notObjectMsg)}},
		// That a table has no policy is told after the authorization, which
		// reads the tags of the table and of its bucket.
		{"GetTablePolicy", func(r target) interface{} {
			return &GetTablePolicyRequest{TableBucketARN: r.arn, Namespace: []string{r.namespace}, Name: r.name}
		}, map[string]answer{"no bucket": noTable, "no table": noTable, "intact": noPolicy,
			"no bucket metadata": noPolicy, "corrupt bucket tags": internal(truncatedMsg), "no table metadata": noTable,
			"corrupt table metadata": internal("failed to unmarshal table metadata"),
			"corrupt table tags":     internal(notObjectMsg), "table policy": ok,
			"table policy, corrupt bucket tags":           internal(truncatedMsg),
			"table policy, corrupt table and bucket tags": internal(truncatedMsg)}},
		{"GetTableMaintenanceConfiguration", func(r target) interface{} {
			return &GetTableMaintenanceConfigurationRequest{TableBucketARN: r.arn, Namespace: []string{r.namespace}, Name: r.name}
		}, with(maintenance, map[string]answer{"corrupt bucket maintenance": ok,
			"corrupt table maintenance": internal("MaintenanceConfiguration"), "corrupt table status": ok})},
		{"GetTableMaintenanceJobStatus", func(r target) interface{} {
			return &GetTableMaintenanceJobStatusRequest{TableBucketARN: r.arn, Namespace: []string{r.namespace}, Name: r.name}
		}, with(maintenance, map[string]answer{"corrupt bucket maintenance": internal(truncatedMsg),
			"corrupt table maintenance":            internal("MaintenanceConfiguration"),
			"corrupt table status":                 internal("MaintenanceJobStatus"),
			"corrupt bucket and table maintenance": internal(truncatedMsg),
			"corrupt table maintenance and status": internal("MaintenanceConfiguration")})},
		{"PutTableMaintenanceConfiguration", func(r target) interface{} {
			return &PutTableMaintenanceConfigurationRequest{TableBucketARN: r.arn, Namespace: []string{r.namespace}, Name: r.name,
				Type: MaintenanceTypeIcebergCompaction, Value: &MaintenanceConfigurationValue{Status: MaintenanceStatusEnabled}}
		}, with(maintenance, map[string]answer{"corrupt bucket maintenance": ok,
			"corrupt table maintenance": internal("failed to unmarshal maintenance configuration"),
			"corrupt table status":      ok})},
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
				// A bucket policy makes the reads evaluate the tags.
				requireOK(t, m, fs, "PutTableBucketPolicy", &PutTableBucketPolicyRequest{TableBucketARN: mustBucketARN(t),
					ResourcePolicy: allowAll})
				for _, c := range changes {
					ext := fs.Get(c.dir, c.name).Extended
					c.edit(ext)
					fs.Put(c.dir, c.name, ext)
				}
				r := target{arn: mustBucketARN(t), namespace: "ns", name: "t"}
				switch state {
				case "no bucket":
					var err error
					if r.arn, err = BuildBucketARN(DefaultRegion, DefaultAccountID, "absentbkt"); err != nil {
						t.Fatal(err)
					}
				case "no namespace":
					r.namespace = "absentns"
				case "no table":
					r.name = "absent"
				}

				code, resp := runHandler(t, m, fs.Client, tc.operation, tc.input(r))
				if code != want.code || resp.Type != want.errType || !strings.Contains(resp.Message, want.message) {
					t.Errorf("%s = %d %q %q, want %d %q containing %q", tc.operation, code, resp.Type, resp.Message,
						want.code, want.errType, want.message)
				}
			})
		}
	}
}
