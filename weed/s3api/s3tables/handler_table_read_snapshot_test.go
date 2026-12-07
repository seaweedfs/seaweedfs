package s3tables

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A table read answers from the table record it looked up. When the table is
// deleted and created again while the read is still deciding, the read used to
// take the metadata from the first record and the policy, tags or maintenance
// configuration and status from the second: a caller the first record denies
// could read its metadata, or the second one's tags, under the second one's
// policy, and a caller the first record allows was refused by, or handed the
// configuration or status of, a record it was never authorized against. The
// answer now follows the first record alone.
func TestTableReadsAnswerFromTheRecordTheyRead(t *testing.T) {
	const (
		allow = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3tables:*","Resource":"*"}]}`
		deny  = `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3tables:*","Resource":"*"}]}`
	)
	readActions := []string{"s3tables:ListTagsForResource", "s3tables:GetTable", "s3tables:GetTablePolicy",
		"s3tables:GetTableMaintenanceConfiguration", "s3tables:GetTableMaintenanceJobStatus"}
	namespacePath := GetNamespacePath(renameTestBucket, "ns")
	tableARN, err := BuildTableARN(DefaultRegion, DefaultAccountID, renameTestBucket, "ns", "t")
	require.NoError(t, err)
	maintenance := func(sizeMB int) []byte {
		return []byte(fmt.Sprintf(
			`{"icebergCompaction":{"status":"enabled","settings":{"icebergCompaction":{"targetFileSizeMB":%d}}}}`, sizeMB))
	}
	maintenanceStatus := func(run string) []byte {
		return []byte(fmt.Sprintf(`{"icebergCompaction":{"status":"Failed","failureMessage":%q}}`, run))
	}

	for _, direction := range []struct {
		name            string
		first, next     string
		answerFromFirst map[string]int
	}{
		{"an allowed table recreated as denied", allow, deny, map[string]int{
			"ListTagsForResource": http.StatusOK,
			"GetTable":            http.StatusOK, "GetTablePolicy": http.StatusOK,
			"GetTableMaintenanceConfiguration": http.StatusOK, "GetTableMaintenanceJobStatus": http.StatusOK}},
		{"a denied table recreated as allowed", deny, allow, map[string]int{
			"ListTagsForResource": http.StatusForbidden,
			"GetTable":            http.StatusNotFound, "GetTablePolicy": http.StatusForbidden,
			"GetTableMaintenanceConfiguration": http.StatusForbidden, "GetTableMaintenanceJobStatus": http.StatusForbidden}},
	} {
		for _, op := range []struct {
			operation string
			input     interface{}
			// first and next mark an answer taken from each record.
			first, next string
		}{
			{"ListTagsForResource", &ListTagsForResourceRequest{ResourceARN: tableARN},
				`"record":"first"`, `"record":"next"`},
			{"GetTable", &GetTableRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "t"},
				"/ns/t/metadata/v3.metadata.json", "s3://recreated/"},
			{"GetTablePolicy", &GetTablePolicyRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "t"},
				`\"Effect\":\"Allow\"`, `\"Effect\":\"Deny\"`},
			{"GetTableMaintenanceConfiguration",
				&GetTableMaintenanceConfigurationRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "t"},
				`"targetFileSizeMB":111`, `"targetFileSizeMB":222`},
			{"GetTableMaintenanceJobStatus",
				&GetTableMaintenanceJobStatusRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "t"},
				`"failureMessage":"first run"`, `"failureMessage":"next run"`},
		} {
			t.Run(direction.name+"/"+op.operation, func(t *testing.T) {
				fs, m := startRenameManager(t)
				m.SetTrusted(false)
				m.SetDefaultAllow(false)
				first := fs.Get(namespacePath, "t").Extended
				first[ExtendedKeyPolicy] = []byte(direction.first)
				first[ExtendedKeyTags] = []byte(`{"record":"first"}`)
				first[ExtendedKeyMaintenance] = maintenance(111)
				first[ExtendedKeyMaintenanceStatus] = maintenanceStatus("first run")
				fs.Put(namespacePath, "t", first)

				nextMeta, err := json.Marshal(tableMetadataInternal{Name: "t", Namespace: "ns", Format: "ICEBERG",
					CreatedAt: time.Now(), OwnerAccountID: DefaultAccountID, MetadataVersion: 1,
					MetadataLocation: "s3://recreated/metadata/v1.metadata.json"})
				require.NoError(t, err)
				next := map[string][]byte{
					ExtendedKeyMetadata:          nextMeta,
					ExtendedKeyMetadataVersion:   []byte("1"),
					ExtendedKeyPolicy:            []byte(direction.next),
					ExtendedKeyTags:              []byte(`{"record":"next"}`),
					ExtendedKeyMaintenance:       maintenance(222),
					ExtendedKeyMaintenanceStatus: maintenanceStatus("next run"),
				}
				// The table is replaced as soon as the read has looked it up
				// once, before any later lookup returns.
				readOnce := false
				fs.OnLookup = func(dir, name string) {
					if !readOnce {
						readOnce = dir == namespacePath && name == "t"
						return
					}
					fs.OnLookup = nil
					fs.Put(namespacePath, "t", next)
				}
				defer func() { fs.OnLookup = nil }()

				code, body := runReadAs(t, m, fs, op.operation, op.input, readActions)
				assert.Equal(t, direction.answerFromFirst[op.operation], code, body)
				// A refused read shows nothing of either record.
				if code == http.StatusOK {
					assert.Contains(t, body, op.first, "the answer is the first record's")
					assert.NotContains(t, body, op.next, "nothing of the record created later is answered")
				}
			})
		}
	}
}

// runReadAs runs operation for a principal that is neither an owner nor the
// admin, granted actions by its identity, and returns the raw answer.
func runReadAs(t *testing.T, m *Manager, fs *s3tablestest.MemFiler, operation string, input interface{}, actions []string) (int, string) {
	t.Helper()
	body, err := json.Marshal(input)
	require.NoError(t, err)
	identity := &testIdentity{Name: "reader", Account: &testIdentityAccount{Id: "reader"}, Actions: actions}
	req, err := newManagerRequest(s3_constants.SetIdentityInContext(assignedCtx(), identity), operation, body, "reader")
	require.NoError(t, err)
	recorder := httptest.NewRecorder()
	m.handler.HandleRequest(recorder, req, NewManagerClient(fs.Client))
	result := recorder.Result()
	defer result.Body.Close()
	answer, err := io.ReadAll(result.Body)
	require.NoError(t, err)
	return result.StatusCode, string(answer)
}
