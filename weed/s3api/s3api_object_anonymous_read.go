package s3api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"path"
	"strings"

	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3lifecycle"
)

type anonymousObjectReadContextKey struct{}

// isAnonymousObjectRead identifies requests deferred by AuthWithPublicRead to
// the selected entry's authorization check. Clients cannot set this marker.
func isAnonymousObjectRead(r *http.Request) bool {
	marked, _ := r.Context().Value(anonymousObjectReadContextKey{}).(bool)
	return marked
}

// isRawObjectRead reports whether a request is a GET or HEAD of an object itself,
// which the ACL of the object can allow, and not of one of its subresources.
func isRawObjectRead(r *http.Request, action Action, bucket, object string) bool {
	if action != s3_constants.ACTION_READ || object == "" || object == "/" ||
		(r.Method != http.MethodGet && r.Method != http.MethodHead) || isSOSAPIObject(strings.TrimPrefix(object, "/")) {
		return false
	}
	// Only GET has a route for ?uploads; a HEAD reads the object.
	if r.Method == http.MethodGet && r.URL.Query().Has("uploads") {
		return false
	}
	resolved := ResolveS3Action(r, string(action), bucket, object)
	return resolved == s3_constants.S3_ACTION_GET_OBJECT || resolved == s3_constants.S3_ACTION_GET_OBJECT_VERSION
}

// deferAnonymousObjectRead only grants entry-dependent authorization to raw
// GET/HEAD reads. Subresources, writes and requests carrying credentials keep
// their normal authentication path; no-auth development mode is unchanged.
func (s3a *S3ApiServer) deferAnonymousObjectRead(r *http.Request, action Action, bucket, object string) (*http.Request, bool) {
	if s3a.iam == nil || !s3a.iam.isEnabled() || !s3a.iam.isAnonymousRequest(r) || !isRawObjectRead(r, action, bucket, object) {
		return r, false
	}
	// A session token without a signature names no session; drop it so it
	// cannot influence identity or policy evaluation downstream.
	r.Header.Del("X-Amz-Security-Token")
	if q := r.URL.Query(); q.Has("X-Amz-Security-Token") {
		q.Del("X-Amz-Security-Token")
		r.URL.RawQuery = q.Encode()
	}

	// Reuse authentication's internal-header sanitization. A public ACL does
	// not require an anonymous identity; a configured one still contributes
	// its permissions and explicit identity-policy denies.
	identity, _, _ := s3a.iam.authenticateRequestInternal(r)
	ctx := recordIdentityInContext(r, identity)
	return r.WithContext(context.WithValue(ctx, anonymousObjectReadContextKey{}, true)), true
}

// publicRead returns the request to serve for a caller who has proved an identity
// that is not allowed the read, or nil. All users, whom a public ACL names, are also
// those who sign their requests, so the caller is treated like an anonymous one: the
// handler authorizes the read of an object on its entry, and a public-read bucket is
// listed. A denial in a policy and a permission boundary still come first.
func (s3a *S3ApiServer) publicRead(r *http.Request, identity *Identity, action Action) *http.Request {
	bucket, object := s3_constants.GetBucketAndObject(r)
	bounded := object
	if isBucketListingRequest(r, action) {
		bounded = s3_constants.GetPrefix(r)
	}
	if !identity.allowsPermissionBoundary(r, action, bucket, bounded) {
		return nil
	}
	if isRawObjectRead(r, action, bucket, object) {
		return r.WithContext(context.WithValue(r.Context(), anonymousObjectReadContextKey{}, true))
	}
	if object != "" && object != "/" || !s3a.isBucketPublicRead(bucket) {
		return nil
	}
	if code, _ := s3a.checkPolicyWithEntry(r, bucket, "", string(action), "", nil); code != s3err.ErrNone ||
		s3a.iam.isActionExplicitlyDeniedByApplicablePolicies(r, identity, action, bucket, "") {
		return nil
	}
	return r
}

// isVersionFileKey reports whether object names a stored version's physical
// filer path rather than a logical key: accepting it would bypass
// GetObjectVersion policies and key-scoped denies on the logical key. Ordinary
// user keys containing ".versions" without version metadata are unaffected.
func (s3a *S3ApiServer) isVersionFileKey(object string, extended map[string][]byte) bool {
	version := string(extended[s3_constants.ExtVersionIdKey])
	return version != "" && s3a.hasVersionFileShape(object) && path.Base(s3_constants.NormalizeObjectKey(object)) == s3a.getVersionFileName(version)
}

// isStoredVersion is isVersionFileKey without the object of a key that ends in
// ".versions/v_null": the only null version in such a folder is a delete marker.
func (s3a *S3ApiServer) isStoredVersion(object string, extended map[string][]byte) bool {
	return s3a.isVersionFileKey(object, extended) && s3lifecycle.VersionIDOfFile(path.Base(object), extended) != ""
}

func (s3a *S3ApiServer) hasVersionFileShape(object string) bool {
	key := strings.TrimSuffix(s3_constants.NormalizeObjectKey(object), "/")
	return strings.HasSuffix(path.Dir(key), s3_constants.VersionsFolder) && strings.HasPrefix(path.Base(key), s3a.getVersionFileName(""))
}

// hasVersionFileName reports whether a version of another key can have object as its
// path: it is named after a generated id, or after the null delete marker.
func (s3a *S3ApiServer) hasVersionFileName(object string) bool {
	marker := map[string][]byte{s3_constants.ExtDeleteMarkerKey: []byte("true")}
	return s3a.hasVersionFileShape(object) && s3lifecycle.VersionIDOfFile(path.Base(object), marker) != ""
}

// markNotVersion gives an object whose key has the name of another key's version the
// id of an object stored without versioning. Without an id the name would count once
// versioning is enabled (see s3lifecycle.VersionIDOfFile).
func (s3a *S3ApiServer) markNotVersion(object string, entry *filer_pb.Entry) {
	if len(entry.Extended[s3_constants.ExtVersionIdKey]) > 0 || !s3a.hasVersionFileShape(object) ||
		s3lifecycle.VersionIDOfFile(path.Base(object), entry.Extended) == "" {
		return
	}
	if entry.Extended == nil {
		entry.Extended = make(map[string][]byte)
	}
	entry.Extended[s3_constants.ExtVersionIdKey] = []byte("null")
}

// authorizeAnonymousObjectRead evaluates policies and ACLs against the same
// entry used for the response, including conditional and versioned reads.
// Explicit policy denies take precedence over every public-access grant.
func (s3a *S3ApiServer) authorizeAnonymousObjectRead(r *http.Request, bucket, object string, extended map[string][]byte) s3err.ErrorCode {
	if s3a.isVersionFileKey(object, extended) {
		return s3err.ErrAccessDenied
	}
	if string(extended[s3_constants.ExtDeleteMarkerKey]) == "true" {
		return s3err.ErrAccessDenied
	}
	// Loading config also synchronizes a cold bucket policy into the engine.
	config, code := s3a.getBucketConfig(bucket)
	if code != s3err.ErrNone {
		return code
	}
	identity, _ := s3_constants.GetIdentityFromContext(r).(*Identity)
	if identity != nil && !identity.allowsPermissionBoundary(r, s3_constants.ACTION_READ, bucket, object) {
		return s3err.ErrAccessDenied
	}
	r = r.WithContext(policy_engine.WithExistingObjectTags(r.Context(), readObjectEntry(extended)))
	code, policyAllowed := s3a.checkPolicyWithEntry(r, bucket, object, string(s3_constants.ACTION_READ), buildPrincipalARN(identity, r), extended)
	if code != s3err.ErrNone {
		return code
	}
	if errCode := s3a.iam.explicitDenyByApplicablePolicies(r, identity, s3_constants.ACTION_READ, bucket, object); errCode != s3err.ErrNone {
		return errCode
	}
	if policyAllowed {
		return s3err.ErrNone
	}
	if identity != nil && s3a.iam.VerifyActionPermission(r, identity, s3_constants.ACTION_READ, bucket, object) == s3err.ErrNone {
		return s3err.ErrNone
	}
	// IgnorePublicAcls leaves an object ACL nothing it could grant here.
	if !config.PublicAccessBlock.ignoresPublicAcls() && !config.aclsDisabled() {
		if data, exists := extended[s3_constants.ExtAmzAclKey]; exists {
			// An explicitly stored ACL replaces the legacy bucket-ACL fallback.
			// Empty, malformed and non-public ACLs must not grant anonymous read.
			var grants []*s3.Grant
			if json.Unmarshal(data, &grants) == nil {
				for _, grant := range grants {
					if grant != nil && grant.Grantee != nil && grant.Grantee.Type != nil && *grant.Grantee.Type == "Group" &&
						grant.Grantee.URI != nil && *grant.Grantee.URI == s3_constants.GranteeGroupAllUsers && grant.Permission != nil &&
						(*grant.Permission == s3_constants.PermissionRead || *grant.Permission == s3_constants.PermissionFullControl) {
						return s3err.ErrNone
					}
				}
			}
			return s3err.ErrAccessDenied
		}
	}
	// Preserve SeaweedFS's bucket-public-read behavior for legacy objects that
	// have no stored object ACL.
	if config.IsPublicRead {
		return s3err.ErrNone
	}
	return s3err.ErrAccessDenied
}

// authorizeAnonymousBucketList reports whether an anonymous caller may learn
// which keys exist in the bucket: bucket listing via policy or identity, or a
// public-read bucket. Anything else masks the miss as AccessDenied.
func (s3a *S3ApiServer) authorizeAnonymousBucketList(r *http.Request, bucket string) s3err.ErrorCode {
	if errCode := s3a.iam.loadBucketPolicy(bucket); errCode != s3err.ErrNone {
		return errCode
	}
	identity, _ := s3_constants.GetIdentityFromContext(r).(*Identity)
	object := s3_constants.NormalizeObjectKey(mux.Vars(r)["object"])
	// The caller's query parameters would otherwise retarget these checks
	// (?policy resolves to GetBucketPolicy) or satisfy a prefix condition on an
	// unrelated subtree, so each runs on a request with a fixed shape: a
	// ListBucket scoped to the probed key, and a plain read of the key itself.
	// A caller that could learn the key's existence either way — by listing or
	// by getting it — gets the real miss.
	listReq := r.Clone(r.Context())
	listReq.URL = &url.URL{Path: "/" + bucket, RawQuery: url.Values{"prefix": {object}}.Encode()}
	// versionId must survive: a read of a specific version resolves to
	// s3:GetObjectVersion, and dropping it would let a GetObject grant answer
	// for versions the caller may not read.
	readQuery := url.Values{}
	if v := r.URL.Query().Get("versionId"); v != "" {
		readQuery.Set("versionId", v)
	}
	readReq := r.Clone(r.Context())
	readReq.URL = &url.URL{Path: "/" + bucket + "/" + object, RawQuery: readQuery.Encode()}

	principal := buildPrincipalARN(identity, r)
	policyAllowed := false
	code, allowed := s3a.checkPolicyWithEntry(listReq, bucket, "", string(s3_constants.ACTION_LIST), principal, nil)
	if code != s3err.ErrNone {
		return code
	}
	policyAllowed = allowed
	if !policyAllowed {
		code, allowed = s3a.checkPolicyWithEntry(readReq, bucket, object, string(s3_constants.ACTION_READ), principal, map[string][]byte{})
		if code != s3err.ErrNone {
			return code
		}
		policyAllowed = allowed
	}
	if errCode := s3a.iam.explicitDenyByApplicablePolicies(listReq, identity, s3_constants.ACTION_LIST, bucket, ""); errCode != s3err.ErrNone {
		return errCode
	}
	if errCode := s3a.iam.explicitDenyByApplicablePolicies(readReq, identity, s3_constants.ACTION_READ, bucket, object); errCode != s3err.ErrNone {
		return errCode
	}
	if policyAllowed {
		return s3err.ErrNone
	}
	if identity != nil &&
		(s3a.iam.VerifyActionPermission(listReq, identity, s3_constants.ACTION_LIST, bucket, "") == s3err.ErrNone ||
			s3a.iam.VerifyActionPermission(readReq, identity, s3_constants.ACTION_READ, bucket, object) == s3err.ErrNone) {
		return s3err.ErrNone
	}
	if config, code := s3a.getBucketConfig(bucket); code == s3err.ErrNone && config.IsPublicRead {
		return s3err.ErrNone
	}
	return s3err.ErrAccessDenied
}

// writeAnonymousAwareNotFound keeps missing-bucket and missing-key misses, and
// a versionId the bucket cannot have, indistinguishable from denied reads for
// anonymous callers: the code only reaches the wire when the caller may list
// the bucket or read the key whatever its entry holds. The denial is
// refined like Auth's, so a malformed bucket name answers InvalidBucketName.
func (s3a *S3ApiServer) writeAnonymousAwareNotFound(w http.ResponseWriter, r *http.Request, bucket string, code s3err.ErrorCode) {
	if isAnonymousObjectRead(r) {
		switch s3a.authorizeAnonymousBucketList(r, bucket) {
		case s3err.ErrNone:
		case s3err.ErrInternalError:
			// As for a key that exists, when the policy cannot be read.
			code = s3err.ErrInternalError
		default:
			identity, _ := s3_constants.GetIdentityFromContext(r).(*Identity)
			code = s3a.iam.refineDenialForBucketName(r, identity, s3err.ErrAccessDenied)
		}
	}
	s3err.WriteErrorResponse(w, r, code)
}
