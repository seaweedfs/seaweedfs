package s3api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// A service account has the rights of its user, and the keys of the user are not for it to manage.
func TestServiceAccountManagesNoKeysOfItsUser(t *testing.T) {
	const everyUser = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:*","Resource":"arn:aws:iam:::user/*"}]}`
	const ownUser = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:*","Resource":"arn:aws:iam:::user/${aws:username}"}]}`
	changes := []string{"CreateAccessKey", "UpdateAccessKey", "DeleteAccessKey", "CreateServiceAccount", "UpdateServiceAccount", "DeleteServiceAccount"}
	removals := []string{"DeleteAccessKey", "DeleteServiceAccount"}
	reads := []string{"GetUser", "ListAccessKeys"}

	for _, tt := range []struct {
		name           string
		policy         string
		userActions    []string
		accountActions []string
		allowed        []string
	}{
		{name: "no grant", allowed: reads},
		{name: "a grant for the user itself", policy: ownUser, allowed: append(removals, reads...)},
		{name: "a grant for every user", policy: everyUser, allowed: append(changes, reads...)},
		{name: "an admin", userActions: []string{"Admin"}, allowed: append(changes, reads...)},
		{name: "limited to Read", userActions: []string{"Admin"}, accountActions: []string{"Read"}},
		{name: "limited to Admin without a grant", accountActions: []string{"Admin"}, allowed: reads},
	} {
		t.Run(tt.name, func(t *testing.T) {
			user := &iam_pb.Identity{
				Name:        "dev",
				Credentials: []*iam_pb.Credential{{AccessKey: "devkey", SecretKey: "devsecret"}},
				Actions:     tt.userActions,
				PolicyNames: []string{"grant"},
			}
			account := &iam_pb.ServiceAccount{
				Id: "sa:dev:1", ParentUser: "dev", Actions: tt.accountActions,
				Credential: &iam_pb.Credential{AccessKey: "accountkey", SecretKey: "accountsecret"},
			}
			config := &iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{user}, ServiceAccounts: []*iam_pb.ServiceAccount{account}}
			if tt.policy != "" {
				config.Policies = []*iam_pb.Policy{{Name: "grant", Content: tt.policy}}
			}
			iam := newTestS3ApiServerWithMemoryIAM(t, []*iam_pb.Identity{user}).iam
			require.NoError(t, iam.ReplaceS3ApiConfiguration(config))

			identity, _, found := iam.LookupByAccessKey("accountkey")
			require.True(t, found)
			own, _, found := iam.LookupByAccessKey("devkey")
			require.True(t, found)
			for _, action := range append(changes, reads...) {
				want := s3err.ErrAccessDenied
				for _, allowed := range tt.allowed {
					if action == allowed {
						want = s3err.ErrNone
					}
				}
				form := url.Values{"UserName": {"dev"}}
				assert.Equal(t, want, iam.authorizeIamActionOn(iamFormRequest(t, form), identity, action, "dev", "arn:aws:iam:::user/dev"), action)
			}
			if !own.isAdmin() {
				assert.Equal(t, s3err.ErrNone, iam.AuthorizeIamAction(iamFormRequest(t, url.Values{}), own, "CreateAccessKey", "dev"), "the key of the user")
			}
		})
	}
}

// It is the same for the session that a service account asks for.
func TestServiceAccountSessionMakesNoKeysOfItsUser(t *testing.T) {
	h := newUserSessionSTS(t)
	require.NoError(t, h.iam.iamIntegration.(*S3IAMIntegration).iamManager.CreatePolicy(context.Background(), "", "OwnKeys", &policy.PolicyDocument{
		Version:   "2012-10-17",
		Statement: []policy.Statement{{Effect: "Allow", Action: []string{"iam:*"}, Resource: []string{"arn:aws:iam:::user/dev"}}},
	}))
	user := sessionUserDev()
	user.PolicyNames = append(user.PolicyNames, "OwnKeys")
	require.NoError(t, h.iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{user},
		ServiceAccounts: []*iam_pb.ServiceAccount{{Id: "sa:dev:1", ParentUser: "dev", Credential: &iam_pb.Credential{
			AccessKey: "accountkey", SecretKey: "accountsecret",
		}}},
	}))
	accountKey := STSCredentials{AccessKeyId: "accountkey", SecretAccessKey: "accountsecret"}
	for _, tt := range []struct {
		name   string
		signer STSCredentials
		want   int
	}{
		{"key of the user", sessionDevKey, http.StatusOK},
		{"session of the user", requestSession(t, h, sessionDevKey, assumeSelf), http.StatusOK},
		{"service account", accountKey, http.StatusForbidden},
		{"session of the service account", requestSession(t, h, accountKey, assumeSelf), http.StatusForbidden},
	} {
		t.Run(tt.name, func(t *testing.T) {
			body := url.Values{"Action": {"CreateAccessKey"}, "UserName": {"dev"}}.Encode()
			req, err := newTestRequest(http.MethodPost, "http://127.0.0.1:8333/", int64(len(body)), strings.NewReader(body))
			require.NoError(t, err)
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			if tt.signer.SessionToken != "" {
				req.Header.Set("X-Amz-Security-Token", tt.signer.SessionToken)
			}
			require.NoError(t, signRequestV4(req, tt.signer.AccessKeyId, tt.signer.SecretAccessKey))
			recorder := httptest.NewRecorder()
			h.iam.AuthIamManagement(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })(recorder, req)
			assert.Equal(t, tt.want, recorder.Code, recorder.Body.String())
		})
	}
}
