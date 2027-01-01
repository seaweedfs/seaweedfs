package s3api

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const (
	revokeKeyA    = "AKIAREVOKEALICE00000"
	revokeSecretA = "alice-secret-for-loopback-tests-only"
	revokeKeyB    = "AKIAREVOKEBOB0000000"
	revokeSecretB = "bob-secret-for-loopback-tests-only00"
	revokeKeyC    = "AKIAREVOKECAROL00000"
	revokeSecretC = "carol-secret-for-loopback-tests-only"
)

func revokeIdentity(name, key, secret string, actions ...string) *iam_pb.Identity {
	identity := &iam_pb.Identity{Name: name, Actions: actions}
	if key != "" {
		identity.Credentials = []*iam_pb.Credential{{AccessKey: key, SecretKey: secret}}
	}
	return identity
}

// newRevokeIAM loads the identities into an IAM that aborts revoked requests.
func newRevokeIAM(t *testing.T, identities ...*iam_pb.Identity) *IdentityAccessManagement {
	t.Helper()
	iam := &IdentityAccessManagement{
		hashes:       make(map[string]*sync.Pool),
		hashCounters: make(map[string]*int32),
		stopChan:     make(chan struct{}),
		inFlight:     newInFlightRequests(),
	}
	go iam.revalidateLoop()
	t.Cleanup(iam.Shutdown)
	require.NoError(t, iam.ReplaceS3ApiConfiguration(&iam_pb.S3ApiConfiguration{Identities: identities}))
	return iam
}

// streamBody answers with a body streamed for three seconds, and reports on
// started once it streams.
func streamBody(started chan<- struct{}) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		started <- struct{}{}
		chunk := make([]byte, 1024)
		for i := 0; i < 300; i++ {
			if _, err := w.Write(chunk); err != nil {
				return
			}
			w.(http.Flusher).Flush()
			select {
			case <-r.Context().Done():
				return
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
}

// serveRevokeS3 serves GET /{bucket}/{object} through auth on a listener like
// the gateway's, answering with streamBody.
func serveRevokeS3(t *testing.T, started chan<- struct{}, auth func(http.HandlerFunc) http.HandlerFunc) string {
	t.Helper()
	stream := streamBody(started)
	router := mux.NewRouter()
	router.Methods(http.MethodGet).Path("/{bucket}/{object:.+}").HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth(stream)(w, s3_constants.EnsureIdentityHolder(r))
	})
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := &http.Server{Handler: router, ConnContext: util.ConnContext}
	go func() { _ = server.Serve(&util.Listener{Listener: listener}) }()
	t.Cleanup(func() { _ = server.Close() })
	return "http://" + listener.Addr().String()
}

func authRead(iam *IdentityAccessManagement) func(http.HandlerFunc) http.HandlerFunc {
	return func(f http.HandlerFunc) http.HandlerFunc { return iam.Auth(f, s3_constants.ACTION_READ) }
}

// download reads an object to its end, signed with key unless it is empty,
// and reports how the read ended.
func download(t *testing.T, url, key, secret string) <-chan error {
	t.Helper()
	req, err := newTestRequest(http.MethodGet, url, 0, nil)
	require.NoError(t, err)
	if key != "" {
		require.NoError(t, signRequestV4(req, key, secret))
	}
	return fetch(req)
}

// fetch reads the response to req to its end, and reports how the read ended.
func fetch(req *http.Request) <-chan error {
	return fetchWith(&http.Transport{}, req)
}

func fetchWith(transport http.RoundTripper, req *http.Request) <-chan error {
	done := make(chan error, 1)
	go func() {
		resp, err := transport.RoundTrip(req)
		if err != nil {
			done <- err
			return
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			done <- fmt.Errorf("status %d", resp.StatusCode)
			return
		}
		_, err = io.Copy(io.Discard, resp.Body)
		done <- err
	}()
	return done
}

func waitStarted(t *testing.T, started <-chan struct{}, n int) {
	t.Helper()
	for range n {
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatal("download did not start")
		}
	}
}

func downloadResult(t *testing.T, done <-chan error, within time.Duration) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(within):
		t.Fatalf("download still running after %v", within)
		return nil
	}
}

// Revoking access aborts the downloads it denies: signed with an access key
// that lost its grant or was deactivated, or anonymous. A download whose
// access stays runs to its end, also when its key's secret is rotated.
func TestAbortRevokedRequests(t *testing.T) {
	const revokeKeyD, revokeSecretD = "AKIAREVOKEDAVE000000", "dave-secret-for-loopback-tests-only0"
	iam := newRevokeIAM(t,
		revokeIdentity("alice", revokeKeyA, revokeSecretA, "Read:bkt"),
		revokeIdentity("bob", revokeKeyB, revokeSecretB, "Read:bkt"),
		revokeIdentity("carol", revokeKeyC, revokeSecretC, "Read:bkt"),
		revokeIdentity("dave", revokeKeyD, revokeSecretD, "Read:bkt"),
		revokeIdentity(s3_constants.AccountAnonymousId, "", "", "Read:bkt"),
	)
	started := make(chan struct{}, 5)
	url := serveRevokeS3(t, started, authRead(iam)) + "/bkt/object"
	alice := download(t, url, revokeKeyA, revokeSecretA)
	bob := download(t, url, revokeKeyB, revokeSecretB)
	carol := download(t, url, revokeKeyC, revokeSecretC)
	dave := download(t, url, revokeKeyD, revokeSecretD)
	anonymous := download(t, url, "", "")
	waitStarted(t, started, 5)

	deactivated := revokeIdentity("dave", revokeKeyD, revokeSecretD, "Read:bkt")
	deactivated.Credentials[0].Status = iamAccessKeyStatusInactive
	require.NoError(t, iam.ReplaceS3ApiConfiguration(&iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{
		revokeIdentity("alice", revokeKeyA, revokeSecretA, "Read:bkt", "Write:bkt"),
		revokeIdentity("bob", revokeKeyB, revokeSecretB),
		revokeIdentity("carol", revokeKeyC, "carol-rotated-secret-for-loopback-only", "Read:bkt"),
		deactivated,
		revokeIdentity(s3_constants.AccountAnonymousId, "", ""),
	}}))

	assert.Error(t, downloadResult(t, bob, time.Second), "bob lost Read")
	assert.Error(t, downloadResult(t, dave, time.Second), "dave's key was deactivated")
	assert.Error(t, downloadResult(t, anonymous, time.Second), "anonymous lost Read")
	assert.NoError(t, downloadResult(t, alice, 5*time.Second), "alice kept Read")
	assert.NoError(t, downloadResult(t, carol, 5*time.Second), "carol's secret was rotated")
}

// A session token sent with a configured key does not keep the request from
// being checked again: it is ignored for such a key.
func TestAbortRevokedRequestsCarryingSessionToken(t *testing.T) {
	iam := newRevokeIAM(t, revokeIdentity("bob", revokeKeyB, revokeSecretB, "Read:bkt"))
	started := make(chan struct{}, 2)
	url := serveRevokeS3(t, started, authRead(iam)) + "/bkt/object"

	v4, err := newTestRequest(http.MethodGet, url, 0, nil)
	require.NoError(t, err)
	v4.Header.Set("X-Amz-Security-Token", "not-a-session-token")
	require.NoError(t, signRequestV4(v4, revokeKeyB, revokeSecretB))

	v2, err := http.NewRequest(http.MethodGet, url, nil)
	require.NoError(t, err)
	v2.Header.Set("Date", time.Now().UTC().Format(http.TimeFormat))
	v2.Header.Set("X-Amz-Security-Token", "not-a-session-token")
	resource, code := iam.encodedResourceV2(v2)
	require.Equal(t, s3err.ErrNone, code)
	v2.Header.Set("Authorization", signatureV2(&Credential{AccessKey: revokeKeyB, SecretKey: revokeSecretB}, v2.Method, resource, v2.URL.Query().Encode(), v2.Header))

	sigV4, sigV2 := fetch(v4), fetch(v2)
	waitStarted(t, started, 2)

	require.NoError(t, iam.ReplaceS3ApiConfiguration(&iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{
		revokeIdentity("bob", revokeKeyB, revokeSecretB),
	}}))

	assert.Error(t, downloadResult(t, sigV4, time.Second), "SigV4: bob lost Read")
	assert.Error(t, downloadResult(t, sigV2, time.Second), "SigV2: bob lost Read")
}

// admitBob runs a request of bob that authenticated at the generation since, and
// returns what its handler got, or nil if it did not run.
func admitBob(iam *IdentityAccessManagement, bob *Identity, since uint64) (*Identity, int) {
	r := httptest.NewRequest(http.MethodDelete, "/bkt/object", nil)
	r.Header.Set(s3_constants.AmzAuthType, "SigV4")
	r = mux.SetURLVars(r, map[string]string{"bucket": "bkt", "object": "object"})
	r = r.WithContext(s3_constants.SetAccessKeyIdInContext(recordIdentityInContext(r, bob), revokeKeyB))
	var served *Identity
	rec := httptest.NewRecorder()
	iam.abortWhenRevoked(func(w http.ResponseWriter, r *http.Request) {
		served, _ = s3_constants.GetIdentityFromContext(r).(*Identity)
	}, bob, s3_constants.ACTION_WRITE, since)(rec, r)
	return served, rec.Code
}

// A request whose access is revoked after it authenticated, but before it is
// tracked, does not reach its handler.
func TestRefuseRequestRevokedBeforeItIsTracked(t *testing.T) {
	for name, now := range map[string][]*iam_pb.Identity{
		"lost the action": {revokeIdentity("bob", revokeKeyB, revokeSecretB, "Read:bkt")},
		"lost the key":    {revokeIdentity("bob", revokeKeyC, revokeSecretC, "Write:bkt")},
		"deleted":         {revokeIdentity("carol", revokeKeyC, revokeSecretC, "Write:bkt")},
	} {
		t.Run(name, func(t *testing.T) {
			iam := newRevokeIAM(t, revokeIdentity("bob", revokeKeyB, revokeSecretB, "Write:bkt"))
			bob, since := iam.lookupByIdentityName("bob"), iam.inFlightGeneration()
			require.NoError(t, iam.ReplaceS3ApiConfiguration(&iam_pb.S3ApiConfiguration{Identities: now}))

			served, status := admitBob(iam, bob, since)
			assert.Nil(t, served, "the handler ran")
			assert.Equal(t, http.StatusForbidden, status)
		})
	}
}

// A request that a change leaves allowed runs as its identity is by then, which
// its handler authorizes the source of a copy with.
func TestRequestAdmittedAcrossChangeHasTheCurrentIdentity(t *testing.T) {
	iam := newRevokeIAM(t, revokeIdentity("bob", revokeKeyB, revokeSecretB, "Write:bkt", "Read:source"))
	bob, since := iam.lookupByIdentityName("bob"), iam.inFlightGeneration()
	require.NoError(t, iam.ReplaceS3ApiConfiguration(&iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{
		revokeIdentity("bob", revokeKeyB, revokeSecretB, "Write:bkt"),
	}}))

	served, status := admitBob(iam, bob, since)
	require.NotNil(t, served)
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, []Action{"Write:bkt"}, served.Actions)
}

// A change made while a request is checked before its handler is checked too.
func TestRefuseRequestRevokedWhileAdmitted(t *testing.T) {
	iam := newRevokeIAM(t, revokeIdentity("bob", revokeKeyB, revokeSecretB, "Write:bkt"))
	slow, checking, release := slowRecheck(t, iam, "bkt")
	bob, since := iam.lookupByIdentityName("bob"), iam.inFlightGeneration()
	iam.revalidateInFlight()
	slow.Store(true)
	go func() {
		<-checking
		assert.NoError(t, iam.ReplaceS3ApiConfiguration(&iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{
			revokeIdentity("bob", revokeKeyB, revokeSecretB),
		}}))
		release()
	}()

	served, status := admitBob(iam, bob, since)
	assert.Nil(t, served, "the handler ran")
	assert.Equal(t, http.StatusForbidden, status)
}

// A bucket policy that starts denying aborts the requests on its bucket only.
func TestAbortRequestsDeniedByBucketPolicy(t *testing.T) {
	iam := newRevokeIAM(t, revokeIdentity("bob", revokeKeyB, revokeSecretB, "Read"))
	iam.policyEngine = NewBucketPolicyEngine()
	started := make(chan struct{}, 2)
	base := serveRevokeS3(t, started, authRead(iam))
	denied := download(t, base+"/bkt/object", revokeKeyB, revokeSecretB)
	other := download(t, base+"/other/object", revokeKeyB, revokeSecretB)
	waitStarted(t, started, 2)

	require.NoError(t, iam.policyEngine.engine.SetBucketPolicy("bkt",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::bkt/*"}]}`))
	iam.revalidateBucketInFlight("bkt")

	assert.Error(t, downloadResult(t, denied, time.Second), "the bucket policy denies bkt")
	assert.NoError(t, downloadResult(t, other, 5*time.Second), "no policy covers other")
}

// A public access block that restricts the bucket denies anonymous callers what
// the bucket policy still allows, so it aborts their requests and no others. A
// request aborted that way must not store a change to the block.
func TestAbortRequestsDeniedByPublicAccessBlock(t *testing.T) {
	const policy = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:*","Resource":["arn:aws:s3:::bkt","arn:aws:s3:::bkt/*"]}]}`
	public, blocked := bucketEntryWithPolicy("bkt", policy), bucketEntryWithPolicy("bkt", policy)
	blocked.Extended[s3_constants.ExtPublicAccessBlockKey] = []byte(testPublicAccessBlockXML)

	s3a, filer := newPublicAccessBlockTestServer(t, public)
	iam := newRevokeIAM(t,
		revokeIdentity(s3_constants.AccountAnonymousId, "", "", "Read:other"),
		revokeIdentity("bob", revokeKeyB, revokeSecretB, "Read"),
	)
	s3a.iam = iam
	s3a.bucketRegistry = NewBucketRegistry(s3a)
	s3a.policyEngine = NewBucketPolicyEngine()
	s3a.policyEngine.RestrictsPublicBuckets = s3a.restrictsPublicBuckets
	iam.policyEngine = s3a.policyEngine
	require.False(t, s3a.restrictsPublicBuckets("bkt"))

	started := make(chan struct{}, 2)
	base := serveRevokeS3(t, started, authRead(iam))
	anonymous := download(t, base+"/bkt/object", "", "")
	signed := download(t, base+"/bkt/object", revokeKeyB, revokeSecretB)
	waitStarted(t, started, 2)

	require.NoError(t, s3a.onBucketMetadataChange(s3a.option.BucketsPath, public, blocked))

	assert.Error(t, downloadResult(t, anonymous, time.Second), "the block denies anonymous callers")
	assert.NoError(t, downloadResult(t, signed, 5*time.Second), "the block leaves bob's access as it is")

	for method, handler := range map[string]http.HandlerFunc{
		http.MethodPut:    s3a.PutPublicAccessBlockHandler,
		http.MethodDelete: s3a.DeletePublicAccessBlockHandler,
	} {
		r := publicAccessBlockRequest(method, "bkt", "<PublicAccessBlockConfiguration/>")
		r.Header.Set(s3_constants.AmzAuthType, "Anonymous")
		iam.abortWhenRevoked(func(w http.ResponseWriter, r *http.Request) {
			iam.revalidateBucketInFlight("bkt")
			select {
			case <-r.Context().Done():
			case <-time.After(5 * time.Second):
				t.Fatal("the denied request was not aborted")
			}
			handler(w, r)
		}, iam.lookupByIdentityName(s3_constants.AccountAnonymousId), s3_constants.ACTION_ADMIN, iam.inFlightGeneration())(httptest.NewRecorder(), r)
		assert.Empty(t, filer.txnSeen, "an aborted %s must not store its change", method)
	}
}

// A request that untracks itself before storing its change to access keeps
// running when that change denies it, while a read the change denies is
// aborted. A request aborted before it untracks itself must not store it.
func TestUntrackInFlightBeforeOwnChange(t *testing.T) {
	iam := newRevokeIAM(t, revokeIdentity("bob", revokeKeyB, revokeSecretB, "Admin"))
	iam.policyEngine = NewBucketPolicyEngine()
	started := make(chan struct{}, 2)
	read := download(t, serveRevokeS3(t, started, authRead(iam))+"/bkt/object", revokeKeyB, revokeSecretB)
	change := download(t, serveRevokeS3(t, started, func(f http.HandlerFunc) http.HandlerFunc {
		return iam.Auth(func(w http.ResponseWriter, r *http.Request) {
			if iam.untrackInFlight(r) {
				f(w, r)
			}
		}, s3_constants.ACTION_PUT_BUCKET_POLICY)
	})+"/bkt/object", revokeKeyB, revokeSecretB)
	waitStarted(t, started, 2)

	require.NoError(t, iam.policyEngine.engine.SetBucketPolicy("bkt",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:*","Resource":["arn:aws:s3:::bkt","arn:aws:s3:::bkt/*"]}]}`))
	iam.revalidateBucketInFlight("bkt")

	assert.Error(t, downloadResult(t, read, time.Second), "the bucket policy denies the read")
	assert.NoError(t, downloadResult(t, change, 5*time.Second), "the change untracked itself first")

	r := mux.SetURLVars(httptest.NewRequest(http.MethodPut, "/bkt?policy", nil), map[string]string{"bucket": "bkt"})
	r.Header.Set(s3_constants.AmzAuthType, "SigV4")
	r = r.WithContext(s3_constants.SetAccessKeyIdInContext(r.Context(), revokeKeyB))
	stored := true
	iam.abortWhenRevoked(func(w http.ResponseWriter, r *http.Request) {
		iam.revalidateBucketInFlight("bkt")
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
			t.Fatal("the denied request was not aborted")
		}
		stored = iam.untrackInFlight(r)
	}, iam.lookupByIdentityName("bob"), s3_constants.ACTION_PUT_BUCKET_POLICY, iam.inFlightGeneration())(httptest.NewRecorder(), r)
	assert.False(t, stored, "an aborted request must not store its change")
}

// A re-check judges time conditions as of when the request was admitted, so a
// grant that expires while the request runs does not abort it.
func TestAbortRevokedRequestsJudgesTimeAsOfAdmission(t *testing.T) {
	iam := newRevokeIAM(t, revokeIdentity("dave", revokeKeyB, revokeSecretB))
	iam.policyEngine = NewBucketPolicyEngine()
	until := time.Now().Add(time.Second).Truncate(time.Second).Add(time.Second)
	require.NoError(t, iam.policyEngine.engine.SetBucketPolicy("bkt", fmt.Sprintf(
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::bkt/*","Condition":{"DateLessThan":{"aws:CurrentTime":%q}}}]}`,
		until.UTC().Format(time.RFC3339))))
	started := make(chan struct{}, 1)
	done := download(t, serveRevokeS3(t, started, authRead(iam))+"/bkt/object", revokeKeyB, revokeSecretB)
	waitStarted(t, started, 1)

	time.Sleep(time.Until(until) + 100*time.Millisecond)
	iam.revalidateInFlight()

	assert.NoError(t, downloadResult(t, done, 5*time.Second), "the grant held when the download was admitted")
}

// A revoked HTTP/2 upload is released from its blocked body read, while a
// download on another stream of the same connection runs to its end.
func TestAbortRevokedHTTP2Upload(t *testing.T) {
	iam := newRevokeIAM(t,
		revokeIdentity("alice", revokeKeyA, revokeSecretA, "Read:bkt"),
		revokeIdentity("bob", revokeKeyB, revokeSecretB, "Write:bkt"),
	)
	started := make(chan struct{}, 2)
	connections := make(chan string, 2)
	uploadRead := make(chan error, 1)
	upload := func(w http.ResponseWriter, r *http.Request) {
		started <- struct{}{}
		_, err := io.Copy(io.Discard, r.Body)
		uploadRead <- err
	}
	route := func(f http.HandlerFunc, action Action) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			connections <- r.Proto + " " + r.RemoteAddr
			iam.Auth(f, action)(w, s3_constants.EnsureIdentityHolder(r))
		}
	}
	router := mux.NewRouter()
	router.Methods(http.MethodGet).Path("/{bucket}/{object:.+}").HandlerFunc(route(streamBody(started), s3_constants.ACTION_READ))
	router.Methods(http.MethodPut).Path("/{bucket}/{object:.+}").HandlerFunc(route(upload, s3_constants.ACTION_WRITE))
	server := httptest.NewUnstartedServer(router)
	server.EnableHTTP2 = true
	server.Config.ConnContext = util.ConnContext
	server.StartTLS()
	t.Cleanup(server.Close)
	transport := server.Client().Transport

	body, bodyWriter := io.Pipe()
	t.Cleanup(func() { _ = bodyWriter.Close() })
	put, err := http.NewRequest(http.MethodPut, server.URL+"/bkt/upload", body)
	require.NoError(t, err)
	put.Header.Set("X-Amz-Content-Sha256", "UNSIGNED-PAYLOAD")
	require.NoError(t, signRequestV4(put, revokeKeyB, revokeSecretB))
	go func() {
		if resp, err := transport.RoundTrip(put); err == nil {
			_ = resp.Body.Close()
		}
	}()
	go func() { _, _ = bodyWriter.Write(make([]byte, 1024)) }()
	get, err := newTestRequest(http.MethodGet, server.URL+"/bkt/object", 0, nil)
	require.NoError(t, err)
	require.NoError(t, signRequestV4(get, revokeKeyA, revokeSecretA))
	alice := fetchWith(transport, get)
	waitStarted(t, started, 2)
	first, second := <-connections, <-connections
	require.Equal(t, first, second, "both streams share one connection")
	require.Contains(t, first, "HTTP/2")

	require.NoError(t, iam.ReplaceS3ApiConfiguration(&iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{
		revokeIdentity("alice", revokeKeyA, revokeSecretA, "Read:bkt"),
		revokeIdentity("bob", revokeKeyB, revokeSecretB),
	}}))

	select {
	case err := <-uploadRead:
		assert.Error(t, err, "bob lost Write")
	case <-time.After(time.Second):
		t.Fatal("bob's upload is still reading its body")
	}
	assert.NoError(t, downloadResult(t, alice, 5*time.Second), "alice's stream on the same connection")
}

// A revoked HTTP/2 download blocked writing to a client that stopped reading
// has its stream reset, also behind the gateway's request tracking.
func TestAbortRevokedHTTP2DownloadBlockedWriting(t *testing.T) {
	iam := newRevokeIAM(t, revokeIdentity("bob", revokeKeyB, revokeSecretB, "Read:bkt"))
	started := make(chan struct{}, 1)
	written := make(chan error, 1)
	writeUntilError := func(w http.ResponseWriter, r *http.Request) {
		started <- struct{}{}
		chunk := make([]byte, 64*1024)
		for {
			if _, err := w.Write(chunk); err != nil {
				written <- err
				return
			}
		}
	}
	router := mux.NewRouter()
	router.Methods(http.MethodGet).Path("/{bucket}/{object:.+}").HandlerFunc(track(iam.Auth(writeUntilError, s3_constants.ACTION_READ), "GET"))
	server := httptest.NewUnstartedServer(router)
	server.EnableHTTP2 = true
	server.Config.ConnContext = util.ConnContext
	server.StartTLS()
	t.Cleanup(server.Close)

	get, err := newTestRequest(http.MethodGet, server.URL+"/bkt/object", 0, nil)
	require.NoError(t, err)
	require.NoError(t, signRequestV4(get, revokeKeyB, revokeSecretB))
	resp, err := server.Client().Transport.RoundTrip(get)
	require.NoError(t, err)
	t.Cleanup(func() { _ = resp.Body.Close() })
	require.Equal(t, "HTTP/2.0", resp.Proto)
	waitStarted(t, started, 1)
	select {
	case err := <-written:
		t.Fatalf("the download stopped writing before the revoke: %v", err)
	case <-time.After(500 * time.Millisecond):
	}

	require.NoError(t, iam.ReplaceS3ApiConfiguration(&iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{
		revokeIdentity("bob", revokeKeyB, revokeSecretB),
	}}))

	select {
	case err := <-written:
		assert.Error(t, err, "bob lost Read")
	case <-time.After(time.Second):
		t.Fatal("bob's download is still blocked writing")
	}
}

// readHook calls before once, when the body is first read.
type readHook struct {
	io.Reader
	before func()
}

func (h *readHook) Read(p []byte) (int, error) {
	if h.before != nil {
		h.before()
		h.before = nil
	}
	return h.Reader.Read(p)
}

// What a handler authorizes from the body of a request is decided on the
// permissions as they are when the body arrives.
func TestBodyIsAuthorizedWithCurrentPermissions(t *testing.T) {
	until := time.Now().Add(time.Hour).UTC()
	locked := &filer_pb.Entry{Name: "locked", Attributes: &filer_pb.FuseAttributes{Mtime: 1}, Extended: map[string][]byte{
		s3_constants.ExtObjectLockModeKey:     []byte(s3_constants.RetentionModeGovernance),
		s3_constants.ExtRetentionUntilDateKey: []byte(fmt.Sprint(time.Now().Add(24 * time.Hour).Unix())),
	}}
	lockConfig := &BucketConfig{Name: "b", Versioning: s3_constants.VersioningEnabled, ObjectLockConfig: &ObjectLockConfiguration{ObjectLockEnabled: s3_constants.ObjectLockEnabled}}
	deletes := `<Delete><Object><Key>k</Key></Object></Delete>`
	for _, tc := range []struct {
		name, method, target, object string
		config                       *BucketConfig
		handler                      func(*S3ApiServer) http.HandlerFunc
		action                       Action
		body                         string
		before, after                []string
		refused, done                string
		changed                      string
		extended                     map[string]string
	}{
		{
			name: "DeleteObjects", method: http.MethodPost, target: "/b?delete", body: deletes,
			handler: func(s *S3ApiServer) http.HandlerFunc { return s.DeleteMultipleObjectsHandler }, action: s3_constants.ACTION_WRITE,
			before: []string{"Write:b"}, after: []string{"Read:b"},
			refused: "<Code>AccessDenied</Code>", done: "<Deleted><Key>k</Key></Deleted>",
		},
		{
			name: "extract", method: http.MethodPut, target: "/b/up/a.zip?extract=zip", object: "up/a.zip", body: string(makeZipArchive(t, map[string]string{"m": "x"})),
			handler: func(s *S3ApiServer) http.HandlerFunc { return s.PutObjectHandler }, action: s3_constants.ACTION_WRITE,
			before: []string{"Write:b"}, after: []string{"Write:b/up/a*"},
			refused: "up/m: AccessDenied", done: `"name":"up/m"`,
		},
		{
			name: "extract a directory", method: http.MethodPut, target: "/b/up/a.zip?extract=zip", object: "up/a.zip", body: string(makeZipArchive(t, map[string]string{"locked/": ""})),
			config:  lockConfig,
			handler: func(s *S3ApiServer) http.HandlerFunc { return s.PutObjectHandler }, action: s3_constants.ACTION_WRITE,
			before: []string{"Write:b", "BypassGovernanceRetention:b"}, after: []string{"Write:b"},
			refused: "up/locked: AccessDenied", done: `{"extracted":null}`,
			changed:  "/buckets/b/up/locked",
			extended: map[string]string{s3_constants.ExtETagKey: "d41d8cd98f00b204e9800998ecf8427e", s3_constants.ExtRetentionUntilDateKey: ""},
		},
		{
			name: "PutObjectRetention", method: http.MethodPut, target: "/b/locked?retention", object: "locked",
			body:    `<Retention><Mode>GOVERNANCE</Mode><RetainUntilDate>` + until.Format(time.RFC3339) + `</RetainUntilDate></Retention>`,
			config:  lockConfig,
			handler: func(s *S3ApiServer) http.HandlerFunc { return s.PutObjectRetentionHandler }, action: s3_constants.ACTION_PUT_OBJECT_RETENTION,
			before: []string{"PutObjectRetention:b", "BypassGovernanceRetention:b"}, after: []string{"PutObjectRetention:b"},
			refused:  "<Code>AccessDenied</Code>",
			changed:  "/buckets/b/locked",
			extended: map[string]string{s3_constants.ExtRetentionUntilDateKey: fmt.Sprint(until.Unix())},
		},
	} {
		for _, revoked := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s revoked=%v", tc.name, revoked), func(t *testing.T) {
				s3a, filer := newExtractTestServer(t)
				filer.entries["/buckets/b"] = &filer_pb.Entry{Name: "b", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
				filer.entries["/buckets/b/k"] = &filer_pb.Entry{Name: "k", Attributes: &filer_pb.FuseAttributes{Mtime: 1}}
				filer.entries["/buckets/b/locked"] = proto.Clone(locked).(*filer_pb.Entry)
				lockedDir := proto.Clone(locked).(*filer_pb.Entry)
				lockedDir.IsDirectory, lockedDir.Attributes.Mime = true, s3_constants.FolderMimeType
				filer.entries["/buckets/b/up/locked"] = lockedDir
				if tc.config != nil {
					s3a.bucketConfigCache.Set("b", tc.config)
				}
				s3a.iam = newRevokeIAM(t, revokeIdentity("bob", revokeKeyB, revokeSecretB, tc.before...))

				req := httptest.NewRequest(tc.method, "http://localhost"+tc.target, nil)
				req.Header.Set("x-amz-content-sha256", "UNSIGNED-PAYLOAD")
				if tc.config != nil {
					req.Header.Set(s3_constants.AmzBypassGovernanceRetention, "true")
				}
				require.NoError(t, signRequestV4(req, revokeKeyB, revokeSecretB))
				hook := &readHook{Reader: bytes.NewReader([]byte(tc.body))}
				if revoked {
					hook.before = func() {
						assert.NoError(t, s3a.iam.ReplaceS3ApiConfiguration(&iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{
							revokeIdentity("bob", revokeKeyB, revokeSecretB, tc.after...),
						}}))
					}
				}
				req.Body, req.ContentLength = io.NopCloser(hook), int64(len(tc.body))
				req = mux.SetURLVars(s3_constants.EnsureIdentityHolder(req), map[string]string{"bucket": "b", "object": tc.object})
				stored := make(map[string]proto.Message)
				for path, entry := range filer.entries {
					stored[path] = proto.Clone(entry)
				}
				rec := httptest.NewRecorder()
				s3a.iam.Auth(tc.handler(s3a), tc.action)(rec, req)
				if revoked {
					assert.Contains(t, rec.Body.String(), tc.refused)
					assert.Len(t, filer.entries, len(stored))
					for path, entry := range stored {
						assert.True(t, proto.Equal(entry, filer.entries[path]), "%s was changed", path)
					}
				} else {
					assert.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
					assert.Contains(t, rec.Body.String(), tc.done)
					if tc.changed != "" {
						require.Contains(t, filer.entries, tc.changed)
					}
					for key, value := range tc.extended {
						assert.Equal(t, value, string(filer.entries[tc.changed].Extended[key]), key)
					}
				}
			})
		}
	}
}

// A request can reach its handler with a newer identity than it was admitted with.
func TestRefreshIdentityGoesByName(t *testing.T) {
	iam := newRevokeIAM(t, revokeIdentity("bob", revokeKeyB, revokeSecretB, "Write:b"))
	admitted := iam.lookupByIdentityName("bob")
	r := httptest.NewRequest(http.MethodPost, "/b?delete", nil)
	r = r.WithContext(context.WithValue(r.Context(), inFlightRequestKey{}, &inFlightRequest{
		req: r, admitted: time.Now(), identity: admitted, source: fromAccessKey, accessKey: revokeKeyB,
	}))
	replace := func(identities ...*iam_pb.Identity) {
		require.NoError(t, iam.ReplaceS3ApiConfiguration(&iam_pb.S3ApiConfiguration{Identities: identities}))
	}
	replace(revokeIdentity("bob", revokeKeyB, revokeSecretB, "Write:b", "Read:b"))
	newer := iam.lookupByIdentityName("bob")
	require.NotSame(t, admitted, newer)

	replace(revokeIdentity("bob", revokeKeyB, revokeSecretB, "Read:b"))
	_, current, code := iam.refreshIdentity(r, newer)
	require.Equal(t, s3err.ErrNone, code)
	require.Same(t, iam.lookupByIdentityName("bob"), current)

	replace()
	_, _, code = iam.refreshIdentity(r, newer)
	require.Equal(t, s3err.ErrAccessDenied, code)
}

// slowRecheck makes the checks on slowBucket wait for release once slow is set, and
// reports each on checking.
func slowRecheck(t *testing.T, iam *IdentityAccessManagement, slowBucket string) (slow *atomic.Bool, checking <-chan struct{}, release func()) {
	t.Helper()
	slow = &atomic.Bool{}
	entered, released := make(chan struct{}, 10), make(chan struct{})
	release = sync.OnceFunc(func() { close(released) })
	t.Cleanup(release)
	iam.policyEngine = NewBucketPolicyEngine()
	iam.primeBucketForIAM = func(bucket string) s3err.ErrorCode {
		if bucket == slowBucket && slow.Load() {
			entered <- struct{}{}
			<-released
		}
		return s3err.ErrNone
	}
	return slow, entered, release
}

// A slow re-check holds up neither a change to identities nor the re-checks of
// other requests.
func TestSlowRecheckHoldsUpNothingElse(t *testing.T) {
	iam := newRevokeIAM(t,
		revokeIdentity("bob", revokeKeyB, revokeSecretB, "Read"),
		revokeIdentity("carol", revokeKeyC, revokeSecretC, "Read"),
	)
	slow, checking, _ := slowRecheck(t, iam, "slow")
	started := make(chan struct{}, 2)
	base := serveRevokeS3(t, started, authRead(iam))
	download(t, base+"/slow/object", revokeKeyB, revokeSecretB)
	carol := download(t, base+"/other/object", revokeKeyC, revokeSecretC)
	waitStarted(t, started, 2)
	slow.Store(true)
	iam.revalidateBucketInFlight("slow")
	waitStarted(t, checking, 1)

	upserted := make(chan error, 1)
	go func() { upserted <- iam.UpsertIdentity(revokeIdentity("carol", revokeKeyC, revokeSecretC)) }()
	require.NoError(t, downloadResult(t, upserted, time.Second), "the change waited for the re-check")
	assert.Error(t, downloadResult(t, carol, time.Second), "carol lost Read")
}

// A re-check that takes too long aborts its request, which would outlive every
// change made until then.
func TestAbortRequestWhoseRecheckTakesTooLong(t *testing.T) {
	iam := newRevokeIAM(t, revokeIdentity("bob", revokeKeyB, revokeSecretB, "Read"))
	iam.inFlight.checkTimeout = 100 * time.Millisecond
	slow, _, _ := slowRecheck(t, iam, "bkt")
	started := make(chan struct{}, 1)
	bob := download(t, serveRevokeS3(t, started, authRead(iam))+"/bkt/object", revokeKeyB, revokeSecretB)
	waitStarted(t, started, 1)

	slow.Store(true)
	iam.revalidateInFlight()

	assert.Error(t, downloadResult(t, bob, time.Second))
}

// A change made while a request is checked again is checked after that.
func TestChangeDuringRecheckIsChecked(t *testing.T) {
	iam := newRevokeIAM(t, revokeIdentity("bob", revokeKeyB, revokeSecretB, "Read"))
	slow, checking, release := slowRecheck(t, iam, "bkt")
	started := make(chan struct{}, 1)
	bob := download(t, serveRevokeS3(t, started, authRead(iam))+"/bkt/object", revokeKeyB, revokeSecretB)
	waitStarted(t, started, 1)
	slow.Store(true)
	iam.revalidateInFlight()
	waitStarted(t, checking, 1)

	require.NoError(t, iam.ReplaceS3ApiConfiguration(&iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{
		revokeIdentity("bob", revokeKeyB, revokeSecretB),
	}}))
	release()

	assert.Error(t, downloadResult(t, bob, time.Second), "bob lost Read")
}

// Denials by reloads that are halfway do not abort a request which the finished
// reloads allow.
func TestRecheckIgnoresReloadsHalfway(t *testing.T) {
	iam := newRevokeIAM(t, revokeIdentity("bob", revokeKeyB, revokeSecretB, "Read"))
	iam.policyEngine = NewBucketPolicyEngine()
	var reloads atomic.Int32
	iam.primeBucketForIAM = func(bucket string) s3err.ErrorCode {
		if reloads.Load() > 0 {
			reloads.Add(-1)
			iam.reloadMu.Lock()
			assert.NoError(t, iam.policyEngine.engine.SetBucketPolicy(bucket,
				`{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::bkt/*"}]}`))
			time.AfterFunc(100*time.Millisecond, func() {
				_ = iam.policyEngine.DeleteBucketPolicy(bucket)
				iam.reloadMu.Unlock()
			})
		}
		return s3err.ErrNone
	}
	started := make(chan struct{}, 1)
	bob := download(t, serveRevokeS3(t, started, authRead(iam))+"/bkt/object", revokeKeyB, revokeSecretB)
	waitStarted(t, started, 1)

	reloads.Store(3)
	iam.revalidateInFlight()

	assert.NoError(t, downloadResult(t, bob, 5*time.Second))
	// On a stalled machine a check can come after its reload and allow.
	assert.Less(t, reloads.Load(), int32(3), "the request was not checked again")
}

// Reloads that keep overlapping the checks of a request do not extend the time
// in which it has to be decided.
func TestOverlappedRechecksShareTheTimeout(t *testing.T) {
	iam := newRevokeIAM(t, revokeIdentity("bob", revokeKeyB, revokeSecretB, "Read"))
	iam.policyEngine = NewBucketPolicyEngine()
	iam.inFlight.checkTimeout = 200 * time.Millisecond
	var reloading atomic.Bool
	var checks atomic.Int32
	iam.primeBucketForIAM = func(string) s3err.ErrorCode {
		if reloading.Load() {
			checks.Add(1)
			time.Sleep(50 * time.Millisecond)
			iam.reloadMu.Lock()
			defer iam.reloadMu.Unlock()
		}
		return s3err.ErrNone
	}
	started := make(chan struct{}, 1)
	bob := download(t, serveRevokeS3(t, started, authRead(iam))+"/bkt/object", revokeKeyB, revokeSecretB)
	waitStarted(t, started, 1)
	require.NoError(t, iam.policyEngine.engine.SetBucketPolicy("bkt",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::bkt/*"}]}`))

	reloading.Store(true)
	iam.revalidateInFlight()

	assert.Error(t, downloadResult(t, bob, time.Second))
	time.Sleep(100 * time.Millisecond)
	assert.LessOrEqual(t, checks.Load(), int32(4), "the checks went on after the timeout")
}

// Unsigned requests are looked up and authorized from the same copy of the
// request, also when changes arrive faster than the checks.
func TestRecheckUnsignedRequestUnderManyChanges(t *testing.T) {
	iam := newRevokeIAM(t, revokeIdentity("bob", revokeKeyB, revokeSecretB, "Read"))
	iam.policyEngine = NewBucketPolicyEngine()
	require.NoError(t, iam.policyEngine.engine.SetBucketPolicy("bkt",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::bkt/*"}]}`))
	started := make(chan struct{}, 1)
	anonymous := download(t, serveRevokeS3(t, started, authRead(iam))+"/bkt/object", "", "")
	waitStarted(t, started, 1)

	for range 2000 {
		iam.revalidateInFlight()
		time.Sleep(50 * time.Microsecond)
	}

	assert.NoError(t, downloadResult(t, anonymous, 5*time.Second))
}
