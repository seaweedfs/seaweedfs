package s3tables

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// An AWS SDK picks the exception it raises from X-Amzn-ErrorType, so an error
// answers there with the name the S3 Tables model declares and keeps its code in
// the body.
func TestErrorAnswersNameTheModelException(t *testing.T) {
	arn := mustBucketARN(t)
	ns := []string{"ns"}
	for _, tc := range []struct {
		name      string
		operation string
		input     interface{}
		denied    bool
		status    int
		code      string
		exception string
	}{
		{"missing table", "GetTable", &GetTableRequest{TableBucketARN: arn, Namespace: ns, Name: "absent"},
			false, http.StatusNotFound, ErrCodeNoSuchTable, "NotFoundException"},
		{"existing namespace", "CreateNamespace", &CreateNamespaceRequest{TableBucketARN: arn, Namespace: ns},
			false, http.StatusConflict, ErrCodeNamespaceAlreadyExists, "ConflictException"},
		{"namespace with a table", "DeleteNamespace", &DeleteNamespaceRequest{TableBucketARN: arn, Namespace: ns},
			false, http.StatusConflict, ErrCodeNamespaceNotEmpty, "ConflictException"},
		{"invalid name", "CreateNamespace", &CreateNamespaceRequest{TableBucketARN: arn, Namespace: []string{"Bad"}},
			false, http.StatusBadRequest, ErrCodeInvalidRequest, "BadRequestException"},
		{"caller without a grant", "CreateNamespace", &CreateNamespaceRequest{TableBucketARN: arn, Namespace: []string{"other"}},
			true, http.StatusForbidden, ErrCodeAccessDenied, "ForbiddenException"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, m := startRenameManager(t)
			identity := "admin"
			if tc.denied {
				m.SetTrusted(false)
				m.SetDefaultAllow(false)
				identity = "other"
			}
			body, err := json.Marshal(tc.input)
			require.NoError(t, err)
			req, err := newManagerRequest(assignedCtx(), tc.operation, body, identity)
			require.NoError(t, err)
			recorder := httptest.NewRecorder()
			m.handler.HandleRequest(recorder, req, NewManagerClient(fs.Client))

			var response S3TablesError
			require.NoError(t, json.NewDecoder(bytes.NewReader(recorder.Body.Bytes())).Decode(&response))
			assert.Equal(t, tc.status, recorder.Code, "%s", recorder.Body)
			assert.Equal(t, tc.code, response.Type)
			assert.Equal(t, tc.exception, recorder.Header().Get("X-Amzn-ErrorType"))
		})
	}
}
