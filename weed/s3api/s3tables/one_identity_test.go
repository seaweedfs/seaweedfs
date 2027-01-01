package s3tables

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
)

// An operation is decided on one identity, and the next one on the identity of its time.
func TestOperationUsesOneIdentity(t *testing.T) {
	client := NewManagerClient(s3tablestest.Start(t).Client)
	asked := 0
	ctx := s3_constants.SetIdentityInContext(context.Background(), s3_constants.CurrentIdentity(func() interface{} {
		asked++
		return &testIdentity{Name: "member", Account: &testIdentityAccount{Id: sharedAccountID}, Actions: []string{"s3tables:*"}}
	}))
	m := NewManager()
	var bucket CreateTableBucketResponse
	namespace := []string{"ns"}
	rest := func(operation, body string) error {
		r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body)).WithContext(ctx)
		r.Header.Set("X-Amz-Target", "S3Tables."+operation)
		recorder := httptest.NewRecorder()
		m.handler.HandleRequest(recorder, r, client)
		return decodeS3TablesHTTPResponse(recorder, nil)
	}
	for name, run := range []func() error{
		func() error {
			return m.Execute(ctx, client, "CreateTableBucket", &CreateTableBucketRequest{Name: "lake"}, &bucket, "member")
		},
		func() error {
			return rest("CreateNamespace", `{"tableBucketARN":"`+bucket.ARN+`","namespace":["ns"]}`)
		},
		func() error {
			return m.Execute(ctx, client, "CreateTable", &CreateTableRequest{TableBucketARN: bucket.ARN, Namespace: namespace, Name: "t", Format: FormatIceberg}, nil, "member")
		},
		func() error {
			r := httptest.NewRequest(http.MethodPost, "/", nil).WithContext(ctx)
			_, err := m.handler.AuthorizeTableActions(r, client, strings.Replace(bucket.ARN, "bucket/lake", "bucket/lake/table/ns/t", 1), PutRowsActions)
			return err
		},
		func() error {
			m.PolicyContext(httptest.NewRequest(http.MethodPost, "/", nil).WithContext(ctx), "lake", "member")
			return nil
		},
	} {
		asked = 0
		require.NoError(t, run(), name)
		assert.Equal(t, 1, asked, name)
	}
}
