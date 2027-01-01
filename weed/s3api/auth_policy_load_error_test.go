package s3api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// policyFiler has policy files by name, and fails to read the ones in broken.
type policyFiler struct {
	filer_pb.SeaweedFilerClient
	files  map[string]string
	broken map[string]bool
}

func (f *policyFiler) WithFilerClient(_ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return fn(f)
}
func (f *policyFiler) AdjustedUrl(*filer_pb.Location) string { return "" }
func (f *policyFiler) GetDataCenter() string                 { return "" }

func (f *policyFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest, _ ...grpc.CallOption) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	if f.broken[req.Name] {
		return nil, status.Error(codes.Unavailable, "filer is down")
	}
	content, found := f.files[req.Name]
	if !found {
		return nil, status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{Name: req.Name, Content: []byte(content)}}, nil
}

func TestRequestNeedsThePoliciesOfItsCaller(t *testing.T) {
	const (
		bucket    = "docs"
		accessKey = "testkey"
		secretKey = "testsecret"
		roleArn   = "arn:aws:iam::111122223333:role/Reader"
	)
	filer := &policyFiler{files: map[string]string{
		"allow.json": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}`,
		"deny.json":  `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"*","Resource":"*"}]}`,
	}}
	closed, cancel := context.WithCancel(context.Background())
	cancel()

	for _, tt := range []struct {
		name     string
		ctx      context.Context
		policies []string
		broken   map[string]bool
		want     s3err.ErrorCode
	}{
		{"refused", context.Background(), []string{"allow", "deny"}, nil, s3err.ErrAccessDenied},
		{"refused after the client closed its side", closed, []string{"allow", "deny"}, nil, s3err.ErrAccessDenied},
		{"no answer without a policy", context.Background(), []string{"allow", "deny"}, map[string]bool{"deny.json": true}, s3err.ErrInternalError},
		{"allowed without a policy that is gone", context.Background(), []string{"allow", "gone"}, nil, s3err.ErrNone},
	} {
		t.Run(tt.name, func(t *testing.T) {
			filer.broken = tt.broken
			mgr := newTestIAMManagerWithPolicyStore(t, "filer")
			mgr.SetFilerClient(filer)
			require.NoError(t, mgr.CreateRole(context.Background(), "", "Reader", &integration.RoleDefinition{
				RoleName: "Reader",
				TrustPolicy: &policy.PolicyDocument{
					Version:   "2012-10-17",
					Statement: []policy.Statement{{Effect: "Allow", Principal: "*", Action: []string{"sts:AssumeRole"}}},
				},
			}))
			iam := &IdentityAccessManagement{iamIntegration: NewS3IAMIntegration(mgr, "")}
			require.NoError(t, iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{{
				Name:        "test",
				Credentials: []*iam_pb.Credential{{AccessKey: accessKey, SecretKey: secretKey}},
				PolicyNames: tt.policies,
			}}}))
			user := iam.lookupByIdentityName("test")
			require.NotNil(t, user)
			admin := *user
			admin.Actions = []Action{s3_constants.ACTION_ADMIN}

			request := func(method, target string) *http.Request {
				return httptest.NewRequest(method, target, nil).WithContext(tt.ctx)
			}
			put := request(http.MethodPut, "/"+bucket+"/key")
			require.Equal(t, tt.want, iam.VerifyActionPermission(put, user, s3_constants.ACTION_WRITE, bucket, "key"), "user")
			require.Equal(t, tt.want, iam.VerifyActionPermission(put, &admin, s3_constants.ACTION_WRITE, bucket, "key"), "admin")
			require.Equal(t, tt.want, iam.decideIdentity(put, user, s3_constants.ACTION_WRITE, bucket, "key", true), "bucket policy allows")
			require.Equal(t, tt.want, iam.AuthorizeObjectDelete(request(http.MethodPost, "/"+bucket+"?delete"), user, bucket, "key", ""), "batch delete")
			require.Equal(t, tt.want, iam.authorizeIamActionOn(request(http.MethodPost, "/"), user, "ListAccessKeys", "test", "arn:aws:iam:::user/test"), "own access keys")

			body := url.Values{"Action": {"AssumeRole"}, "Version": {"2011-06-15"}, "RoleArn": {roleArn}, "RoleSessionName": {"session"}}.Encode()
			req, err := newTestRequest(http.MethodPost, "http://sts.seaweedfs.test/", int64(len(body)), strings.NewReader(body))
			require.NoError(t, err)
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			require.NoError(t, signRequestV4(req, accessKey, secretKey))
			rec := httptest.NewRecorder()
			NewSTSHandlers(mgr.GetSTSService(), iam).handleAssumeRole(rec, req.WithContext(tt.ctx))
			wantStatus := map[s3err.ErrorCode]int{
				s3err.ErrNone:          http.StatusOK,
				s3err.ErrAccessDenied:  http.StatusForbidden,
				s3err.ErrInternalError: http.StatusInternalServerError,
			}[tt.want]
			require.Equal(t, wantStatus, rec.Code, rec.Body.String())
		})
	}
}
