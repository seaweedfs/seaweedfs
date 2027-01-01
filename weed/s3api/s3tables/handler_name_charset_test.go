package s3tables

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"

	"github.com/stretchr/testify/require"
)

func TestNameValidationAllowsHyphens(t *testing.T) {
	// Hyphen interior is accepted (Iceberg REST clients use names like these).
	require.NoError(t, validateNamespacePart("rest-integration-test"))
	if _, err := validateTableName("test-create-table"); err != nil {
		t.Fatalf("hyphenated table name rejected: %v", err)
	}

	// A leading or trailing hyphen on a namespace is still rejected (must start
	// and end with a letter or digit), as are characters outside the charset.
	require.Error(t, validateNamespacePart("-leading"))
	require.Error(t, validateNamespacePart("trailing-"))
	require.Error(t, validateNamespacePart("Upper"))

	// Table names must still start with a letter or digit and stay in charset.
	if _, err := validateTableName("-leading"); err == nil {
		t.Fatal("table name with leading hyphen should be rejected")
	}
	if _, err := validateTableName("Upper"); err == nil {
		t.Fatal("uppercase table name should be rejected")
	}
}

func TestParseTableFromARNAllowsHyphens(t *testing.T) {
	bucket, ns, table, err := parseTableFromARN("arn:aws:s3tables:us-east-1:123456789012:bucket/my-bucket/table/rest-integration-test/test-create-table")
	require.NoError(t, err)
	require.Equal(t, "my-bucket", bucket)
	require.Equal(t, "rest-integration-test", ns)
	require.Equal(t, "test-create-table", table)
}

// A table bucket is in /buckets like any other, and the filer stores use the name
// filemeta themselves.
func TestCreateTableBucketRefusesReservedName(t *testing.T) {
	fs := s3tablestest.Start(t)
	m := NewManager()

	for _, format := range []string{"", FormatIceberg, FormatLance} {
		status, resp := runHandler(t, m, fs.Client, "CreateTableBucket", &CreateTableBucketRequest{Name: "filemeta", Format: format})
		require.Equal(t, http.StatusBadRequest, status)
		require.Equal(t, ErrCodeInvalidRequest, resp.Type)
		require.Nil(t, fs.Get(TablesPath, "filemeta"))
	}

	// one that exists already can still be used and deleted
	bucketMeta, err := json.Marshal(tableBucketMetadata{Name: "filemeta", OwnerAccountID: DefaultAccountID})
	require.NoError(t, err)
	fs.Put(TablesPath, "filemeta", map[string][]byte{
		ExtendedKeyTableBucket: []byte("true"),
		ExtendedKeyMetadata:    bucketMeta,
	})
	const arn = "arn:aws:s3tables:::bucket/filemeta"
	requireOK(t, m, fs, "GetTableBucket", &GetTableBucketRequest{TableBucketARN: arn})
	requireOK(t, m, fs, "DeleteTableBucket", &DeleteTableBucketRequest{TableBucketARN: arn})
	require.Nil(t, fs.Get(TablesPath, "filemeta"))
}
