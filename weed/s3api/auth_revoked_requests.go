package s3api

import (
	"context"
	"io"
	"maps"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// inFlightRequests holds the requests the S3 auth middleware admitted for a
// configured identity, so a change to identities, policies, a bucket policy or
// a public access block that revokes their access aborts them, rather than
// letting a download or upload that started before the change run to its end.
//
// Only the middleware's decision is checked again, and as of when the request
// was admitted: time conditions such as aws:CurrentTime, and a key's
// expiration, are evaluated at that time, so expiry alone never aborts a
// request. STS and JWT sessions are not tracked, so their requests run to
// their end: re-validating a session token also checks its expiry. Nor is what a handler authorizes itself: anonymous reads a
// public ACL or bucket policy allows, browser form uploads, the source of a
// copy, and conditions on object tags. A handler that learns from the body what
// to authorize uses refreshIdentity for it.
type inFlightRequests struct {
	mu       sync.Mutex
	requests map[*inFlightRequest]struct{}
	// Re-checks waiting for revalidateLoop: of every request, or of those on
	// these buckets.
	all     bool
	buckets map[string]struct{}
	kick    chan struct{}
	// generation counts scheduled re-checks, so a request whose access changed
	// while it was being admitted is checked again once it is tracked.
	generation atomic.Uint64
	// A request that cannot be decided again within checkTimeout is aborted.
	checkTimeout time.Duration
}

// identitySource is how a re-check finds a request's identity again.
type identitySource int

const (
	// A session (JWT, STS), which is not tracked.
	fromSession identitySource = iota
	// Signed with a configured access key.
	fromAccessKey
	// No signature or token: anonymous, or a client certificate.
	fromUnsigned
	// A configured identity whose signing key the request did not record.
	fromName
)

type inFlightRequest struct {
	// req is a copy taken before the handler ran, which may change the
	// original, and judged as of admitted. Only revalidate uses it.
	req      *http.Request
	admitted time.Time
	identity *Identity
	action   Action
	bucket   string
	source   identitySource
	// The key the request was signed with. Removing or deactivating it revokes
	// the request; giving it a new secret is a rotation, which does not.
	accessKey string
	cancel    context.CancelFunc
	// An HTTP/1.x request is aborted by closing its connection. An HTTP/2
	// connection carries other streams, so such a request has its context
	// canceled, its body closed and its stream reset instead.
	conn   net.Conn
	body   io.Closer
	stream *http.ResponseController
	// due counts the re-checks that are asked for and not done yet, so that one
	// revalidate at a time uses req.
	due atomic.Int64
	// served is what recordServedObjectEntry keeps.
	served atomic.Pointer[map[string][]byte]
}

func newInFlightRequests() *inFlightRequests {
	return &inFlightRequests{
		requests:     make(map[*inFlightRequest]struct{}),
		kick:         make(chan struct{}, 1),
		checkTimeout: 30 * time.Second,
	}
}

// inFlightGeneration is taken before a request authenticates and handed to
// abortWhenRevoked.
func (iam *IdentityAccessManagement) inFlightGeneration() uint64 {
	if iam.inFlight == nil {
		return 0
	}
	return iam.inFlight.generation.Load()
}

// abortWhenRevoked wraps the handler of an authorized request, so the request
// is checked again whenever its access may have changed, and aborted once it
// is denied. since is the generation from before the request authenticated.
func (iam *IdentityAccessManagement) abortWhenRevoked(f http.HandlerFunc, identity *Identity, action Action, since uint64) http.HandlerFunc {
	tracked := iam.inFlight
	if tracked == nil || identity == nil {
		return f
	}
	return func(w http.ResponseWriter, r *http.Request) {
		source, cred := iam.identitySource(r, identity)
		if source == fromSession {
			f(w, r)
			return
		}
		ctx, cancel := context.WithCancel(r.Context())
		defer cancel()
		r = r.WithContext(ctx)
		bucket, _ := s3_constants.GetBucketAndObject(r)
		admitted := time.Now()
		req := &inFlightRequest{req: r.Clone(policy_engine.WithRequestTime(ctx, admitted)), admitted: admitted, identity: identity, action: action, bucket: bucket, source: source, cancel: cancel}
		if cred != nil {
			req.accessKey = cred.AccessKey
		}
		if r.ProtoMajor == 1 {
			req.conn = util.ConnFromContext(ctx)
		} else {
			req.body = r.Body
			req.stream = http.NewResponseController(w)
		}
		r = r.WithContext(context.WithValue(ctx, inFlightRequestKey{}, req))
		// A change since the request authenticated is checked before the handler
		// runs: a later abort does not stop one that is done with the client.
		// Until due is 0, revalidate leaves req alone.
		due := int64(1)
		req.due.Store(due)
		tracked.add(req)
		defer tracked.remove(req)
		for checked := since; due > 0; due = req.due.Add(-due) {
			for now := tracked.generation.Load(); now != checked; now = tracked.generation.Load() {
				checked = now
				current, errCode := iam.authorizeInFlight(req)
				if errCode == s3err.ErrNone && !tracked.tracks(req) {
					errCode = s3err.ErrAccessDenied
				}
				if errCode != s3err.ErrNone {
					s3err.WriteErrorResponse(w, r, iam.refineDenialForBucketName(r, current, errCode))
					return
				}
				r.Header.Set(s3_constants.AmzAccountId, current.Account.Id)
				r = r.WithContext(recordIdentityInContext(r, current))
			}
		}
		f(w, r)
	}
}

// decidedByHandler is the action of a request that the middleware only
// authenticates, so that all there is to check again is its identity.
const decidedByHandler Action = "(decided by the handler)"

// abortWhenIdentityGone is abortWhenRevoked for a request that its handler
// authorizes, in each step and often from the body: those of the table catalogs,
// S3 Vectors and the IAM API. It is aborted once its key
// or identity is gone, and until then the handler finds the identity in the
// context as it is by then.
func (iam *IdentityAccessManagement) abortWhenIdentityGone(f http.HandlerFunc, identity *Identity, since uint64) http.HandlerFunc {
	return iam.abortWhenRevoked(func(w http.ResponseWriter, r *http.Request) {
		if req, ok := r.Context().Value(inFlightRequestKey{}).(*inFlightRequest); ok {
			r = r.WithContext(s3_constants.SetIdentityInContext(r.Context(), iam.followIdentity(req, r, since)))
		}
		f(w, r)
	}, identity, decidedByHandler, since)
}

// AbortWhenIdentityGone is called before a request of the catalog and vector
// servers authenticates, and returns what serves it after that.
func (s3a *S3ApiServer) AbortWhenIdentityGone(f http.HandlerFunc) http.HandlerFunc {
	if s3a.iam == nil || !s3a.iam.isEnabled() {
		return f
	}
	since := s3a.iam.inFlightGeneration()
	return func(w http.ResponseWriter, r *http.Request) {
		identity, _ := s3_constants.GetIdentityFromContext(r).(*Identity)
		s3a.iam.abortWhenIdentityGone(f, identity, since)(w, r)
	}
}

// followIdentity looks the identity of req up again only after a change.
func (iam *IdentityAccessManagement) followIdentity(req *inFlightRequest, r *http.Request, since uint64) s3_constants.CurrentIdentity {
	// Not req itself: its copy of the request belongs to revalidate.
	if req.source == fromUnsigned {
		r = r.Clone(r.Context())
	}
	lookup := &inFlightRequest{req: r, admitted: req.admitted, identity: req.identity, source: req.source, accessKey: req.accessKey}
	var mu sync.Mutex
	current, asOf := req.identity, since
	return func() interface{} {
		mu.Lock()
		defer mu.Unlock()
		for now := iam.inFlightGeneration(); now != asOf; now = iam.inFlightGeneration() {
			asOf = now
			if identity := iam.settledIdentity(lookup); identity != nil {
				current = identity
				continue
			}
			iam.inFlight.abortBecause(req, "its access was revoked")
			current = &Identity{Name: req.identity.Name, Account: req.identity.Account, PrincipalArn: req.identity.PrincipalArn, Disabled: true}
		}
		return current
	}
}

// settledIdentity is currentIdentity, but an identity that is missing while a
// reload installs the configuration in steps is looked up again after it.
func (iam *IdentityAccessManagement) settledIdentity(req *inFlightRequest) *Identity {
	identity := iam.currentIdentity(req)
	for identity == nil {
		reloads := iam.reloadMu.waitIdle()
		if identity = iam.currentIdentity(req); iam.reloadMu.count.Load() == reloads {
			break
		}
	}
	return identity
}

type inFlightRequestKey struct{}

// recordServedObjectEntry keeps the entry a tracked request was authorized
// against, so a re-check decides tag conditions on the version being served
// rather than on the one current by then. An entry the handler authorizes for
// anything else, such as the source of a copy, is not the one to check again.
func recordServedObjectEntry(r *http.Request, bucket, object string, action Action, extended map[string][]byte) {
	req, ok := r.Context().Value(inFlightRequestKey{}).(*inFlightRequest)
	if !ok || action != req.action || policy_engine.RequestVersionId(r) != policy_engine.RequestVersionId(req.req) {
		return
	}
	if ownBucket, ownObject := s3_constants.GetBucketAndObject(req.req); bucket != ownBucket || object != ownObject {
		return
	}
	extended = maps.Clone(readObjectEntry(extended))
	req.served.Store(&extended)
}

// recheckRequest returns the request to authorize again, with the tags of the
// entry it serves once there is one.
func (req *inFlightRequest) recheckRequest() *http.Request {
	if served := req.served.Load(); served != nil {
		return req.req.WithContext(policy_engine.WithExistingObjectTags(req.req.Context(), *served))
	}
	return req.req
}

// untrackInFlight stops re-checking r before it stores a change to access,
// which would otherwise judge r by its own change and abort it after the
// change is stored. It reports false when r was aborted already, so the change
// must not be stored.
func (iam *IdentityAccessManagement) untrackInFlight(r *http.Request) bool {
	req, ok := r.Context().Value(inFlightRequestKey{}).(*inFlightRequest)
	if !ok || iam == nil || iam.inFlight == nil {
		return true
	}
	return iam.inFlight.remove(req)
}

// identitySource tells from how the request authenticated how a re-check finds
// its identity again, and the credential it was signed with.
func (iam *IdentityAccessManagement) identitySource(r *http.Request, identity *Identity) (identitySource, *Credential) {
	// The header below is not set for the tokens and API keys of the catalogs.
	if key, secret := s3_constants.StoredCredentialFromContext(r.Context()); key != "" {
		return fromAccessKey, &Credential{AccessKey: key, SecretKey: secret}
	}
	switch r.Header.Get(s3_constants.AmzAuthType) {
	case "Anonymous", "Certificate":
		return fromUnsigned, nil
	case "Jwt":
		return fromSession, nil
	case "SigV4", "SigV2":
		// A token tolerated for a configured key is marked ignored.
		if extractSessionToken(r) != "" {
			return fromSession, nil
		}
	}
	key := s3_constants.GetAccessKeyIdFromContext(r)
	iam.m.RLock()
	defer iam.m.RUnlock()
	for _, cred := range identity.Credentials {
		if key != "" && cred.AccessKey == key {
			return fromAccessKey, cred
		}
	}
	return fromName, nil
}

// currentIdentity returns the request's identity as the configuration has it
// now, or nil when it no longer authenticates the request.
func (iam *IdentityAccessManagement) currentIdentity(req *inFlightRequest) *Identity {
	var identity *Identity
	switch req.source {
	case fromAccessKey:
		var cred *Credential
		var found bool
		if identity, cred, found = iam.lookupByAccessKey(req.accessKey); !found || cred.Expiration > 0 && cred.Expiration < req.admitted.Unix() {
			return nil
		}
	case fromUnsigned:
		if identity, _, _ = iam.authenticateUnsigned(req.req); identity == nil {
			identity = iam.asEveryone(req.req)
		}
	default:
		if identity = iam.lookupByIdentityName(req.identity.Name); identity != nil && identity.Disabled {
			return nil
		}
	}
	if identity == nil || identity.Name != req.identity.Name {
		return nil
	}
	return identity
}

// refreshIdentity returns a tracked request and its identity as the
// configuration has it now, for a handler to authorize what it read from the
// body: the client decides when it sends that, which can be after a change that
// the re-check of the URL has nothing against.
func (iam *IdentityAccessManagement) refreshIdentity(r *http.Request, identity *Identity) (*http.Request, *Identity, s3err.ErrorCode) {
	req, ok := r.Context().Value(inFlightRequestKey{}).(*inFlightRequest)
	if !ok || identity == nil || identity.Name != req.identity.Name {
		return r, identity, s3err.ErrNone
	}
	// Not req itself: its copy of the request belongs to revalidate.
	current := iam.currentIdentity(&inFlightRequest{req: r, admitted: req.admitted, identity: req.identity, source: req.source, accessKey: req.accessKey})
	if current == nil {
		return r, nil, s3err.ErrAccessDenied
	}
	if current != identity {
		r = r.WithContext(recordIdentityInContext(r, current))
	}
	return r, current, s3err.ErrNone
}

// revalidateInFlight schedules a re-check of every request in flight.
func (iam *IdentityAccessManagement) revalidateInFlight() {
	iam.scheduleRevalidation("")
}

// revalidateBucketInFlight schedules a re-check of the requests on bucket.
func (iam *IdentityAccessManagement) revalidateBucketInFlight(bucket string) {
	if bucket != "" {
		iam.scheduleRevalidation(bucket)
	}
}

// scheduleRevalidation re-checks the requests on bucket, or all of them.
func (iam *IdentityAccessManagement) scheduleRevalidation(bucket string) {
	if iam == nil || iam.inFlight == nil {
		return
	}
	t := iam.inFlight
	t.mu.Lock()
	if bucket == "" {
		t.all = true
	} else {
		if t.buckets == nil {
			t.buckets = make(map[string]struct{})
		}
		t.buckets[bucket] = struct{}{}
	}
	// Bumped before pending can take this scope, so a request tracked after
	// that pass sees the change.
	t.generation.Add(1)
	t.mu.Unlock()
	select {
	case t.kick <- struct{}{}:
	default:
	}
}

// revalidateLoop runs the re-checks outside their callers, which can hold
// locks that authorization takes itself. Each request has its own goroutine: a
// bucket policy and the requests on the bucket decide how long a check takes,
// and that must not hold up the other requests.
func (iam *IdentityAccessManagement) revalidateLoop() {
	t := iam.inFlight
	for {
		select {
		case <-iam.stopChan:
			return
		case <-t.kick:
		}
		for _, req := range t.pending() {
			if req.due.Add(1) == 1 {
				go iam.revalidate(req)
			}
		}
	}
}

// revalidate aborts req when its access was revoked.
func (iam *IdentityAccessManagement) revalidate(req *inFlightRequest) {
	for due := req.due.Load(); due > 0; due = req.due.Add(-due) {
		if !iam.inFlight.tracks(req) {
			continue
		}
		if _, errCode := iam.authorizeInFlight(req); errCode != s3err.ErrNone {
			iam.inFlight.abortBecause(req, "its access was revoked")
		}
	}
}

// authorizeInFlight decides req again, and returns its identity as it is now. It
// lets a running reload finish, but does not keep the next one waiting while it
// decides. A denial that a reload overlapped is decided again: it can be of
// identities installed without their policies.
func (iam *IdentityAccessManagement) authorizeInFlight(req *inFlightRequest) (*Identity, s3err.ErrorCode) {
	left := iam.inFlight.checkTimeout
	for {
		reloads := iam.reloadMu.waitIdle()
		start := time.Now()
		overdue := time.AfterFunc(left, func() {
			iam.inFlight.abortBecause(req, "its access could not be checked again in time")
		})
		identity, errCode := iam.currentIdentity(req), s3err.ErrAccessDenied
		if identity != nil {
			errCode = iam.authorizeRequest(req.recheckRequest(), identity, req.action)
		}
		overdue.Stop()
		left -= time.Since(start)
		if errCode == s3err.ErrNone || left <= 0 || iam.reloadMu.count.Load() == reloads {
			return identity, errCode
		}
	}
}

// reloadLock is a mutex that counts how often it was taken, which tells a check
// that does not hold it whether a reload started meanwhile.
type reloadLock struct {
	sync.Mutex
	count atomic.Uint64
}

func (l *reloadLock) Lock() {
	l.Mutex.Lock()
	l.count.Add(1)
}

// waitIdle returns the count once no reload is running.
func (l *reloadLock) waitIdle() uint64 {
	l.Mutex.Lock()
	defer l.Mutex.Unlock()
	return l.count.Load()
}

func (t *inFlightRequests) abortBecause(req *inFlightRequest, reason string) {
	if t.abort(req) {
		glog.V(0).Infof("aborted %s %s of %s: %s", req.req.Method, req.req.URL.Path, req.identity.Name, reason)
	}
}

func (t *inFlightRequests) add(req *inFlightRequest) {
	t.mu.Lock()
	t.requests[req] = struct{}{}
	t.mu.Unlock()
}

func (t *inFlightRequests) tracks(req *inFlightRequest) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	_, tracked := t.requests[req]
	return tracked
}

// remove reports whether req was still tracked, that is not aborted.
func (t *inFlightRequests) remove(req *inFlightRequest) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	_, tracked := t.requests[req]
	delete(t.requests, req)
	return tracked
}

// pending takes the requests waiting for a re-check.
func (t *inFlightRequests) pending() []*inFlightRequest {
	t.mu.Lock()
	defer t.mu.Unlock()
	var requests []*inFlightRequest
	for req := range t.requests {
		if _, onBucket := t.buckets[req.bucket]; t.all || onBucket {
			requests = append(requests, req)
		}
	}
	t.all, t.buckets = false, nil
	return requests
}

// abort ends a request that is still in flight. It holds mu, which remove
// takes before the handler returns, so the connection it closes is still
// serving this request and not a later one on the same keep-alive connection.
func (t *inFlightRequests) abort(req *inFlightRequest) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, ok := t.requests[req]; !ok {
		return false
	}
	delete(t.requests, req)
	req.cancel()
	if req.conn != nil {
		_ = req.conn.Close()
		return true
	}
	if req.body != nil {
		_ = req.body.Close()
	}
	if req.stream != nil {
		// A deadline in the past resets the stream, releasing a write blocked
		// on a client that stopped reading.
		_ = req.stream.SetWriteDeadline(time.Now())
	}
	return true
}
