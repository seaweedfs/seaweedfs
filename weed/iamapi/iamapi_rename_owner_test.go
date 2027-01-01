package iamapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// AuthorizeIamAction leaves the owner of the key in AuthorizedOwner.
func TestIamApiKeyOfARenamedUser(t *testing.T) {
	srv, cm, _ := iamApiServerWithCredentialManager()
	require.NoError(t, cm.CreateUser(context.Background(), &iam_pb.Identity{Name: "bob", Credentials: []*iam_pb.Credential{{AccessKey: "key", SecretKey: "secret"}}}))

	for owner, want := range map[string]int{"alice": http.StatusConflict, "bob": http.StatusOK} {
		r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader("Action=GetAccessKeyLastUsed&AccessKeyId=key&AuthorizedOwner="+owner))
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rr := httptest.NewRecorder()
		srv.DoActions(rr, r)
		assert.Equal(t, want, rr.Code, owner)
	}
}
