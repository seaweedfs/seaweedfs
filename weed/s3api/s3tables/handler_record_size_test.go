package s3tables

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sendRaw sends the body as a client wrote it: json.Marshal would escape it.
func sendRaw(t *testing.T, m *Manager, fs *s3tablestest.MemFiler, operation, body string) *httptest.ResponseRecorder {
	t.Helper()
	require.LessOrEqual(t, len(body), MaxRequestBodySize)
	req, err := newManagerRequest(assignedCtx(), operation, []byte(body), "admin")
	require.NoError(t, err)
	recorder := httptest.NewRecorder()
	m.handler.HandleRequest(recorder, req, NewManagerClient(fs.Client))
	return recorder
}

func TestRecordIsStoredAtTheSizeItWasSent(t *testing.T) {
	fs, m := startRenameManager(t)
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	target := func(name string) string {
		return `{"tableBucketARN":"` + mustBucketARN(t) + `","namespace":["ns"],"name":"` + name + `",`
	}
	full := `{"properties":{"x":"` + strings.Repeat("<&>", (MaxRequestBodySize-1024)/3) + `"}}`
	metadata := `"metadata":{"fullMetadata":` + full + `}}`
	for _, tc := range []struct{ operation, name, fields string }{
		{"UpdateTable", "t", ""},
		{"CreateTable", "created", `"format":"ICEBERG",`},
		{"RegisterTable", "registered", `"metadataLocation":"` + renameLocation("ns/registered/metadata/v1.metadata.json") + `",`},
		{"CreateView", "view", ""},
		{"UpdateView", "view", ""},
	} {
		recorder := sendRaw(t, m, fs, tc.operation, target(tc.name)+tc.fields+metadata)
		require.Equal(t, http.StatusOK, recorder.Code, "%s: %.300s", tc.operation, recorder.Body)
		record := fs.Get(nsPath, tc.name).Extended[ExtendedKeyMetadata]
		assert.LessOrEqual(t, len(record), MaxRequestBodySize+1024, tc.operation)
		var stored tableMetadataInternal
		require.NoError(t, json.Unmarshal(record, &stored))
		assert.True(t, full == string(stored.Metadata.FullMetadata), "%s stored other metadata", tc.operation)
	}
	recorder := sendRaw(t, m, fs, "GetTable", target("t")[:len(target("t"))-1]+"}")
	require.Equal(t, http.StatusOK, recorder.Code)
	assert.LessOrEqual(t, recorder.Body.Len(), MaxRequestBodySize+2048)
}

// Requests that are each within the limit do not add up to a record over it,
// and a record that is over it can be read, changed, made smaller and deleted.
func TestRecordSizeLimit(t *testing.T) {
	fs, m := startRenameManager(t)
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	table := `{"tableBucketARN":"` + mustBucketARN(t) + `","namespace":["ns"],"name":"t"`
	text := func(size int) string { return `"` + strings.Repeat("a", size) + `"` }
	update := func(metadata string) int {
		return sendRaw(t, m, fs, "UpdateTable", table+`,"metadata":{`+metadata+`}}`).Code
	}
	half := maxRecordSize / 2
	assert.Equal(t, http.StatusOK, update(`"fullMetadata":`+text(half)))
	before := fs.Get(nsPath, "t").Extended[ExtendedKeyMetadata]
	recorder := sendRaw(t, m, fs, "UpdateTable", table+`,"metadata":{"iceberg":{"tableUuid":`+text(half)+`}}}`)
	assert.Equal(t, http.StatusBadRequest, recorder.Code)
	assert.Contains(t, recorder.Body.String(), ErrRecordTooLarge.Error())
	assert.Equal(t, before, fs.Get(nsPath, "t").Extended[ExtendedKeyMetadata])

	var record tableMetadataInternal
	require.NoError(t, json.Unmarshal(before, &record))
	record.Metadata = &TableMetadata{Iceberg: &IcebergMetadata{TableUUID: "u"}, FullMetadata: json.RawMessage(text(maxRecordSize))}
	large, err := json.Marshal(record)
	require.NoError(t, err)
	fs.Put(nsPath, "t", map[string][]byte{ExtendedKeyMetadata: large})

	assert.Equal(t, http.StatusOK, sendRaw(t, m, fs, "GetTable", table+"}").Code)
	assert.Equal(t, http.StatusOK, update(""))
	assert.Equal(t, http.StatusBadRequest, update(`"iceberg":{"tableUuid":"longer"}`))
	renamed := sendRaw(t, m, fs, "RenameTable", `{"tableBucketARN":"`+mustBucketARN(t)+`","sourceNamespace":["ns"],"sourceName":"t","destNamespace":["ns"],"destName":"a-longer-name"}`)
	assert.Equal(t, http.StatusOK, renamed.Code, "%.300s", renamed.Body)
	table = strings.Replace(table, `"name":"t"`, `"name":"a-longer-name"`, 1)
	assert.Equal(t, http.StatusOK, update(`"fullMetadata":`+text(half)))
	assert.Less(t, len(fs.Get(nsPath, "a-longer-name").Extended[ExtendedKeyMetadata]), maxRecordSize)

	fs.Put(nsPath, "a-longer-name", map[string][]byte{ExtendedKeyMetadata: large})
	deleted := sendRaw(t, m, fs, "DeleteTable", table+"}")
	assert.Equal(t, http.StatusOK, deleted.Code, "%.300s", deleted.Body)
}

func TestMetadataLocationLength(t *testing.T) {
	prefix := renameLocation("ns/t/metadata/")
	for _, character := range []string{"a", "é"} {
		location := prefix + strings.Repeat(character, maxMetadataLocationLength-len(prefix))
		assert.NoError(t, ValidateMetadataLocation(FormatIceberg, location, renameTestBucket, "ns"))
		assert.Error(t, ValidateMetadataLocation(FormatIceberg, location+character, renameTestBucket, "ns"))
	}
}
