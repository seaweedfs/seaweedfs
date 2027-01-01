package s3api

import (
	"context"
	"crypto/md5"
	"encoding/base64"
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

func (f *policyFiler) withFilerClient(_ context.Context, _ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return fn(f)
}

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
		rolePath  = "arn:aws:iam::111122223333:role/"
	)
	filer := &policyFiler{files: map[string]string{
		"allow.json": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"*","Resource":"*"}]}`,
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
			mgr.SetFilerClient(filer.withFilerClient)
			mgr.SetUserStore(&mockUserStore{})
			for role, principal := range map[string]any{
				"TrustsAll":     "*",
				"TrustsAccount": map[string]any{"AWS": "arn:aws:iam::111122223333:root"},
			} {
				require.NoError(t, mgr.CreateRole(context.Background(), "", role, &integration.RoleDefinition{
					RoleName: role,
					TrustPolicy: &policy.PolicyDocument{
						Version:   "2012-10-17",
						Statement: []policy.Statement{{Effect: "Allow", Principal: principal, Action: []string{"sts:AssumeRole"}}},
					},
				}))
			}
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

			wantStatus := map[s3err.ErrorCode]int{
				s3err.ErrNone:          http.StatusOK,
				s3err.ErrAccessDenied:  http.StatusForbidden,
				s3err.ErrInternalError: http.StatusInternalServerError,
			}[tt.want]
			sts := NewSTSHandlers(mgr.GetSTSService(), iam)
			for name, call := range map[string]struct {
				handle http.HandlerFunc
				form   url.Values
			}{
				"role that trusts all":         {sts.handleAssumeRole, url.Values{"Action": {"AssumeRole"}, "RoleArn": {rolePath + "TrustsAll"}, "RoleSessionName": {"session"}}},
				"role that trusts the account": {sts.handleAssumeRole, url.Values{"Action": {"AssumeRole"}, "RoleArn": {rolePath + "TrustsAccount"}, "RoleSessionName": {"session"}}},
				"no role":                      {sts.handleAssumeRole, url.Values{"Action": {"AssumeRole"}, "RoleSessionName": {"session"}}},
				"federation token":             {sts.handleGetFederationToken, url.Values{"Action": {"GetFederationToken"}, "Name": {"federated"}}},
			} {
				call.form.Set("Version", "2011-06-15")
				body := call.form.Encode()
				req, err := newTestRequest(http.MethodPost, "http://sts.seaweedfs.test/", int64(len(body)), strings.NewReader(body))
				require.NoError(t, err)
				req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
				require.NoError(t, signRequestV4(req, accessKey, secretKey))
				rec := httptest.NewRecorder()
				call.handle(rec, req.WithContext(tt.ctx))
				require.Equal(t, wantStatus, rec.Code, "%s: %s", name, rec.Body.String())
			}
		})
	}
}

// A refusal that is decided again on the tags of the object is an error if that needs a
// policy of the caller that cannot be read.
func TestRecheckNeedsThePoliciesOfTheCaller(t *testing.T) {
	with := func(r *http.Request, headers ...string) *http.Request {
		for i := 0; i < len(headers); i += 2 {
			r.Header.Set(headers[i], headers[i+1])
		}
		return r
	}
	requests := map[string]struct {
		handle func(*S3ApiServer, http.ResponseWriter, *http.Request)
		make   func() *http.Request
	}{
		"CopyObject": {(*S3ApiServer).CopyObjectHandler, func() *http.Request {
			return with(objectRequest(http.MethodPut, "copy", "", ""), "X-Amz-Copy-Source", "/b/source")
		}},
		"UploadPartCopy": {(*S3ApiServer).CopyObjectPartHandler, func() *http.Request {
			return with(objectRequest(http.MethodPut, "copy", "partNumber=1&uploadId=id", ""), "X-Amz-Copy-Source", "/b/source")
		}},
		"RenameObject": {(*S3ApiServer).RenameObjectHandler, func() *http.Request {
			return with(objectRequest(http.MethodPut, "renamed", "renameObject", ""), s3_constants.AmzRenameSource, "source")
		}},
		"DeleteObjects": {(*S3ApiServer).DeleteMultipleObjectsHandler, func() *http.Request {
			body := `<Delete><Object><Key>source</Key></Object></Delete>`
			sum := md5.Sum([]byte(body))
			return with(objectRequest(http.MethodPost, "", "delete", body), "Content-Md5", base64.StdEncoding.EncodeToString(sum[:]))
		}},
		"mount write": {(*S3ApiServer).putMountSSES3Object, func() *http.Request {
			query := url.Values{
				s3_constants.MountSSES3CollectionQuery: {"tenant"},
				s3_constants.MountSSES3InodeQuery:      {"42"},
				s3_constants.MountSSES3RevisionQuery:   {"17"},
				s3_constants.MountSSES3UploadQuery:     {"6ba7b810-9dad-11d1-80b4-00c04fd430c8"},
				s3_constants.MountSSES3RangesQuery:     {"0-1"},
			}
			return with(objectRequest(http.MethodPost, "source", query.Encode(), "x"), "If-Match", `"etag"`, s3_constants.AmzChecksumSHA256, "sum")
		}},
	}
	for name, request := range requests {
		t.Run(name, func(t *testing.T) {
			policies := &policyFiler{files: map[string]string{
				"own.json": `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:*","Resource":"*"}]}`,
			}}
			s3a, filer, _ := routedNotificationServer(t, "")
			mgr := newTestIAMManagerWithPolicyStore(t, "filer")
			mgr.SetFilerClient(policies.withFilerClient)
			s3a.iam.isAuthEnabled = true
			s3a.iam.iamIntegration = NewS3IAMIntegration(mgr, "")
			s3a.policyEngine = NewBucketPolicyEngine()
			s3a.iam.policyEngine = s3a.policyEngine
			require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("b", `{"Version":"2012-10-17","Statement":[
			{"Effect":"Allow","Principal":"*","Action":"s3:*","Resource":"arn:aws:s3:::b/*"},
			{"Effect":"Deny","Principal":"*","Action":["s3:GetObject","s3:DeleteObject"],"Resource":"arn:aws:s3:::b/*",
			 "Condition":{"StringNotEquals":{"s3:ExistingObjectTag/status":"public"}}}]}`))
			filer.entries["/buckets/b/source"] = &filer_pb.Entry{Name: "source", Attributes: &filer_pb.FuseAttributes{}, Extended: statusTags("public")}

			// An unreadable policy is not cached, so it goes first.
			for _, tt := range []struct {
				broken map[string]bool
				want   string
			}{
				{map[string]bool{"own.json": true}, "<Code>InternalError</Code>"},
				{nil, "<Code>AccessDenied</Code>"},
			} {
				policies.broken = tt.broken
				r := request.make()
				r = r.WithContext(s3_constants.SetIdentityInContext(r.Context(), &Identity{Name: "test", Account: &AccountAdmin, PolicyNames: []string{"own"}}))
				rec := httptest.NewRecorder()
				request.handle(s3a, rec, r)
				require.Contains(t, rec.Body.String(), tt.want)
				require.NotNil(t, filer.entry("/buckets/b/source"))
			}
		})
	}
}
