package s3api

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/aws/credentials"
	v4 "github.com/aws/aws-sdk-go/aws/signer/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/credential/memory"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/iceberg"
	"github.com/seaweedfs/seaweedfs/weed/s3api/lance"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3vectors"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func replaceIdentities(t *testing.T, iam *IdentityAccessManagement, identities ...*iam_pb.Identity) {
	t.Helper()
	assert.NoError(t, iam.ReplaceS3ApiConfiguration(&iam_pb.S3ApiConfiguration{Identities: identities}))
}

// The catalogs authorize a request in its handler, which finds the identity as it is by
// then. The request ends with its key or identity, and not with any other change.
func TestCatalogRequestFollowsItsIdentity(t *testing.T) {
	bob := func(actions ...string) *iam_pb.Identity {
		return revokeIdentity("bob", revokeKeyB, revokeSecretB, actions...)
	}
	carol := revokeIdentity("carol", revokeKeyC, revokeSecretC, "Read")
	sign := func(t *testing.T, r *http.Request) { require.NoError(t, signRequestV4(r, revokeKeyB, revokeSecretB)) }
	for name, api := range map[string]struct {
		wrap func(*S3ApiServer, http.HandlerFunc) http.HandlerFunc
		sign func(*testing.T, *http.Request)
	}{
		"Iceberg": {func(s3a *S3ApiServer, f http.HandlerFunc) http.HandlerFunc {
			return iceberg.NewServer(s3a, s3a).Auth(f)
		}, sign},
		"Lance": {func(s3a *S3ApiServer, f http.HandlerFunc) http.HandlerFunc { return lance.NewServer(s3a, s3a).Auth(f) }, sign},
		"Lance with an API key": {func(s3a *S3ApiServer, f http.HandlerFunc) http.HandlerFunc {
			server := lance.NewServer(s3a, s3a)
			server.SetCredentialValidator(s3a)
			return server.Auth(f)
		}, func(t *testing.T, r *http.Request) {
			r.Header.Set("x-api-key", revokeKeyB+":"+revokeSecretB)
			r.Header.Set(s3_constants.AmzAuthType, "Jwt") // as a client can send it
		}},
		"S3 Vectors": {func(s3a *S3ApiServer, f http.HandlerFunc) http.HandlerFunc {
			auth := s3vectors.NewServer(s3a, s3a, nil).Auth(f)
			return func(w http.ResponseWriter, r *http.Request) { auth(w, s3_constants.EnsureIdentityHolder(r)) }
		}, sign},
		"S3 Tables": {func(s3a *S3ApiServer, f http.HandlerFunc) http.HandlerFunc { return s3a.authenticateS3Tables(f) }, sign},
		"rows": {func(s3a *S3ApiServer, f http.HandlerFunc) http.HandlerFunc {
			return s3a.rowsRoute("GetChannel", s3_constants.ACTION_READ, 0, func(w http.ResponseWriter, r *http.Request, _ rowsTarget) { f(w, r) })
		}, sign},
	} {
		t.Run(name, func(t *testing.T) {
			iam := newRevokeIAM(t, bob("Read", "Write"), carol)
			s3a := &S3ApiServer{iam: iam, cb: &CircuitBreaker{}, option: &S3ApiServerOption{}}
			requests, steps := make(chan *http.Request), make(chan func(*http.Request))
			ended := make(chan *http.Request, 1)
			handler := api.wrap(s3a, func(w http.ResponseWriter, r *http.Request) {
				requests <- r
				for {
					select {
					case step := <-steps:
						step(r)
					case <-r.Context().Done():
						ended <- r
						return
					}
				}
			})
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			server := &http.Server{Handler: handler, ConnContext: util.ConnContext}
			go func() { _ = server.Serve(&util.Listener{Listener: listener}) }()
			t.Cleanup(func() { _ = server.Close() })

			req, err := newTestRequest(http.MethodGet, "http://"+listener.Addr().String()+"/rows?"+rowsQuery(rowsTestTableARN), 0, nil)
			require.NoError(t, err)
			api.sign(t, req)
			response := make(chan error, 1)
			go func() {
				resp, err := http.DefaultClient.Do(req)
				if err == nil {
					_ = resp.Body.Close()
				}
				response <- err
			}()
			var r *http.Request
			select {
			case r = <-requests:
			case err := <-response:
				t.Fatalf("the handler did not run: %v", err)
			}

			// The handler is asked for the identity, or finds its request ended.
			identityNow := func() *Identity {
				found := make(chan *Identity, 1)
				select {
				case steps <- func(r *http.Request) {
					identity, _ := s3_constants.GetIdentityFromContext(r).(*Identity)
					found <- identity
				}:
					return <-found
				case <-ended:
					require.Fail(t, "the request was ended")
					return nil
				}
			}
			admitted := identityNow()
			require.NotNil(t, admitted)
			assert.Same(t, admitted, identityNow(), "looked up without a change")

			replaceIdentities(t, iam, bob("Read"))
			assert.Equal(t, []Action{"Read"}, identityNow().Actions)
			replaceIdentities(t, iam, bob("Read", "List"), carol)
			assert.Equal(t, []Action{"Read", "List"}, identityNow().Actions)
			require.NoError(t, r.Context().Err())

			replaceIdentities(t, iam, revokeIdentity("bob", revokeKeyA, revokeSecretA, "Read"))
			gone := s3_constants.GetIdentityFromContext(<-ended).(*Identity)
			assert.True(t, gone.Disabled)
			assert.Empty(t, gone.Actions)
			assert.Error(t, <-response)
		})
	}
}

// A handler that asks for the identity before the re-check has run gets none of its
// permissions, and the request ends there.
func TestIdentityGoneIsSeenAtOnce(t *testing.T) {
	iam := newRevokeIAM(t, revokeIdentity("bob", revokeKeyB, revokeSecretB, "Write"))
	iam.Shutdown() // no re-checks
	bob, since := iam.lookupByIdentityName("bob"), iam.inFlightGeneration()
	r := httptest.NewRequest(http.MethodPost, "/", nil)
	r = r.WithContext(s3_constants.SetStoredAccessKeyIdInContext(recordIdentityInContext(r, bob), revokeKeyB, revokeSecretB))
	iam.abortWhenIdentityGone(func(w http.ResponseWriter, r *http.Request) {
		replaceIdentities(t, iam, revokeIdentity("carol", revokeKeyC, revokeSecretC, "Write"))
		identity := s3_constants.GetIdentityFromContext(r).(*Identity)
		assert.True(t, identity.Disabled)
		assert.Empty(t, identity.Actions)
		assert.Error(t, r.Context().Err())
	}, bob, since)(httptest.NewRecorder(), r)
}

// The rows of PutRows arrive after the request was authorized.
func TestPutRowsIsAuthorizedAgainAfterAChange(t *testing.T) {
	grants := make([]string, len(rowsTestPutActions))
	for i, action := range rowsTestPutActions {
		grants[i] = string(action)
	}
	for name, tc := range map[string]struct {
		actions []string
		status  int
		message string
	}{
		"allowed":     {grants, http.StatusBadRequest, "row ingestion is not enabled for this table"},
		"not allowed": {grants[:1], http.StatusForbidden, "not authorized to perform PutRows on this table"},
	} {
		t.Run(name, func(t *testing.T) {
			s3a, router := newRowsTestServer(t)
			s3a.iam = newRevokeIAM(t, revokeIdentity("bob", "bob", "bob-secret", grants...))
			r := newSignedPutRows(t, "bob", rowsQuery(rowsTestTableARN), []byte("{\"id\":1}\n"))
			r.Header.Set("X-Amz-Content-Sha256", unsignedPayload)
			signRowsRequest(t, r, "bob", nil)
			r.Body = io.NopCloser(&beforeRead{Reader: strings.NewReader("{\"id\":1}\n"), run: func() {
				replaceIdentities(t, s3a.iam, revokeIdentity("bob", "bob", "bob-secret", tc.actions...))
			}})
			got := serveRows(router, r)
			assert.Equal(t, tc.status, got.status)
			assert.Contains(t, got.message, tc.message)
		})
	}
}

// beforeRead calls run once, when it is first read.
type beforeRead struct {
	io.Reader
	run func()
}

func (b *beforeRead) Read(p []byte) (int, error) {
	if b.run != nil {
		b.run()
		b.run = nil
	}
	return b.Reader.Read(p)
}

// An IAM request is decided on the permissions as they are when its body is there, and
// again if they change before its turn.
func TestIamRequestUsesThePermissionsOfItsTurn(t *testing.T) {
	ctx := context.Background()
	create := url.Values{"Action": {"CreateUser"}, "UserName": {"new"}}.Encode()
	config := func(identities ...*iam_pb.Identity) *iam_pb.S3ApiConfiguration {
		return &iam_pb.S3ApiConfiguration{Identities: identities}
	}
	for change, now := range map[string]*iam_pb.S3ApiConfiguration{
		"allowed":     config(revokeIdentity("bob", revokeKeyB, revokeSecretB, "Admin", "Read")),
		"not allowed": config(revokeIdentity("bob", revokeKeyB, revokeSecretB, "Read")),
		"key gone":    config(revokeIdentity("bob", revokeKeyC, revokeSecretC, "Admin")),
		"deleted":     config(revokeIdentity("carol", revokeKeyC, revokeSecretC, "Admin")),
	} {
		for _, route := range []string{"UnifiedPostHandler", "AuthIamManagement"} {
			// The signature for iam is checked with the body, the one for s3 before it.
			for _, when := range []string{"iam", "s3", "turn"} {
				t.Run(change+" "+route+" "+when, func(t *testing.T) {
					store := &memory.MemoryStore{}
					require.NoError(t, store.Initialize(nil, ""))
					shared := &sharedStore{MemoryStore: store}
					cm := &credential.CredentialManager{Store: shared}
					before := config(revokeIdentity("bob", revokeKeyB, revokeSecretB, "Admin"))
					require.NoError(t, store.SaveConfiguration(ctx, before))
					iam := newRevokeIAM(t, before.Identities...)
					iam.SetCredentialManagerForTest(cm)
					api := &EmbeddedIamApi{iam: iam, credentialManager: cm}
					s3a := &S3ApiServer{iam: iam, embeddedIam: api, cb: &CircuitBreaker{}, option: &S3ApiServerOption{}}
					handler := s3a.UnifiedPostHandler
					if route == "AuthIamManagement" {
						handler = iam.AuthIamManagement(api.DoActions)
					}

					apply := func() {
						assert.NoError(t, store.SaveConfiguration(ctx, now))
						assert.NoError(t, iam.ReplaceS3ApiConfiguration(now))
					}
					body := &beforeRead{Reader: strings.NewReader(create)}
					service := when
					if when == "turn" {
						service, shared.changeByOther = "iam", apply
					} else {
						body.run = apply
					}
					req := httptest.NewRequest(http.MethodPost, "http://localhost/", nil)
					req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
					req.Header.Set("X-Amz-Content-Sha256", getSHA256Hash([]byte(create)))
					_, err := v4.NewSigner(credentials.NewStaticCredentials(revokeKeyB, revokeSecretB, "")).Sign(req, strings.NewReader(create), service, rowsTestRegion, time.Now())
					require.NoError(t, err)
					req.Body, req.ContentLength = io.NopCloser(body), int64(len(create))

					recorder := httptest.NewRecorder()
					handler(recorder, req)
					_, err = store.GetUser(ctx, "new")
					if change == "allowed" {
						assert.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
						assert.NoError(t, err)
					} else {
						assert.Equal(t, http.StatusForbidden, recorder.Code, recorder.Body.String())
						assert.ErrorIs(t, err, credential.ErrUserNotFound)
					}
				})
			}
		}
	}
}
