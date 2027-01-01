package s3api

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	weediam "github.com/seaweedfs/seaweedfs/weed/iam"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// A Deny for the anonymous identity, by the ARN that GetUser returns or by its name in a
// condition, holds for requests without credentials, whatever gives them access.
func TestBucketPolicyDeniesTheAnonymousIdentity(t *testing.T) {
	const statement = `{"Effect":"%s",%s,"Action":"s3:*","Resource":["arn:aws:s3:::b","arn:aws:s3:::b/*"]%s}`
	deny := func(principal, condition string) string { return fmt.Sprintf(statement, "Deny", principal, condition) }
	byName := `"Principal":{"AWS":["` + weediam.UserArn("bob") + `","` + weediam.UserArn(s3_constants.AccountAnonymousId) + `"]}`
	allActions := []string{"Read:b", "Write:b", "List:b"}
	allowAll := fmt.Sprintf(statement, "Allow", `"Principal":{"AWS":"*"}`, "")

	for _, tt := range []struct {
		name    string
		actions []string
		policy  []string
		allowed bool
	}{
		{"actions of the identity", allActions, []string{deny(`"Principal":"*"`, `,"Condition":{"StringEquals":{"aws:username":"bob"}}`)}, true},
		{"actions, and a Deny for the ARN", allActions, []string{deny(byName, "")}, false},
		{"actions, and a Deny for the name", allActions, []string{deny(`"Principal":"*"`, `,"Condition":{"StringEquals":{"aws:username":"anonymous"}}`)}, false},
		{"actions, and a Deny for the type", allActions, []string{deny(`"Principal":"*"`, `,"Condition":{"StringEquals":{"aws:PrincipalType":"Anonymous"}}`)}, false},
		{"policy for everyone", nil, []string{allowAll}, true},
		{"policy for everyone, and a Deny for the ARN", nil, []string{allowAll, deny(byName, "")}, false},
		{"policy for everyone but the ARN", nil, []string{fmt.Sprintf(statement, "Allow", strings.Replace(byName, "Principal", "NotPrincipal", 1), "")}, false},
		{"policy for the ARN", nil, []string{fmt.Sprintf(statement, "Allow", byName, "")}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s3a, filer := newAnonymousReadTestServer(t)
			filer.entries["/buckets/b/o"] = anonymousReadEntry([]byte(`[]`))
			require.NoError(t, s3a.iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{
				{Name: s3_constants.AccountAnonymousId, Actions: tt.actions},
				{Name: "bob", Actions: allActions, Credentials: []*iam_pb.Credential{{AccessKey: "bobkey", SecretKey: "bobsecret"}}},
			}}))
			require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("b", `{"Version":"2012-10-17","Statement":[`+strings.Join(tt.policy, ",")+`]}`))

			rec := serveAnonymousRead(s3a, http.MethodGet, "o", "", nil)
			assert.Equal(t, tt.allowed, rec.Code == http.StatusOK, "read: %d %s", rec.Code, rec.Body.String())
			for _, request := range []struct {
				method, object string
				action         Action
			}{
				{http.MethodPut, "o", s3_constants.ACTION_WRITE},
				{http.MethodDelete, "o", s3_constants.ACTION_WRITE},
				{http.MethodGet, "", s3_constants.ACTION_LIST},
			} {
				r := httptest.NewRequest(request.method, "/b/"+request.object, http.NoBody)
				r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": request.object})
				_, errCode := s3a.iam.authRequest(r, request.action)
				assert.Equal(t, tt.allowed, errCode == s3err.ErrNone, "%s /b/%s: %v", request.method, request.object, errCode)
			}
			// A key of DeleteObjects.
			r := httptest.NewRequest(http.MethodPost, "/b?delete", http.NoBody)
			anonymous, found := s3a.iam.LookupAnonymous()
			require.True(t, found)
			errCode := s3a.iam.AuthorizeObjectDelete(r, anonymous, "b", "o", "")
			assert.Equal(t, tt.allowed, errCode == s3err.ErrNone, "key of DeleteObjects: %v", errCode)
		})
	}
}
