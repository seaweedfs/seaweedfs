package s3api

import (
	"context"
	"net/http"
	"net/url"
	"strings"

	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// putObjectACLContextKey carries validated ACL metadata to each object creation
// path without exposing an internal header that a client could forge.
type putObjectACLContextKey struct{}

type putObjectACLMetadata struct {
	extended         map[string][]byte
	grants           []*s3.Grant
	canned           string
	preserveMountACL bool
}

// putObjectACLValue ignores unsigned V2 query ACLs and rejects ambiguity.
// Headers stay untouched because authentication verifies the original request.
func putObjectACLValue(r *http.Request, query url.Values, header string) (string, s3err.ErrorCode) {
	// Preserve SigV2's header-only ACL behavior: arbitrary query parameters
	// are not in its canonical resource and must have no effect on grants.
	switch getRequestAuthType(r) {
	case authTypeSignedV2, authTypePresignedV2:
		query = nil
	}
	var queryValues []string
	queryPresent := false
	for key, values := range query {
		if strings.EqualFold(key, header) {
			queryPresent = true
			queryValues = append(queryValues, values...)
		}
	}
	if queryPresent {
		if len(queryValues) != 1 {
			// V4 sorts duplicate values when signing. Choosing the first value
			// would let reordering change the effective ACL without resigning.
			return "", s3err.ErrInvalidRequest
		}
	}
	values := r.Header.Values(header)
	if header == s3_constants.AmzCannedAcl && len(values) > 1 {
		return "", s3err.ErrInvalidRequest
	}
	value := strings.Join(values, ",")
	if queryPresent {
		if len(values) > 0 && value != queryValues[0] {
			return "", s3err.ErrInvalidRequest
		}
		value = queryValues[0]
	}
	return value, s3err.ErrNone
}

// withEffectiveACLHeaders returns r with the ACL headers as they count, its canned
// ACL, and whether it has custom grants. Presigners can hoist ACL headers into the
// signed query string. r itself is preserved for signature checks.
func withEffectiveACLHeaders(r *http.Request) (aclRequest *http.Request, canned string, custom bool, code s3err.ErrorCode) {
	aclRequest = r.Clone(r.Context())
	query := parseRequestQuery(r)
	for _, header := range []string{s3_constants.AmzAclFullControl, s3_constants.AmzAclRead, s3_constants.AmzAclReadAcp, s3_constants.AmzAclWrite, s3_constants.AmzAclWriteAcp} {
		value, code := putObjectACLValue(r, query, header)
		if code != s3err.ErrNone {
			return r, "", false, code
		}
		if value != "" {
			custom = true
			aclRequest.Header.Set(header, value)
		}
	}
	if canned, code = putObjectACLValue(r, query, s3_constants.AmzCannedAcl); code != s3err.ErrNone {
		return r, "", false, code
	}
	aclRequest.Header.Set(s3_constants.AmzCannedAcl, canned)
	return aclRequest, canned, custom, s3err.ErrNone
}

// putObjectACLPolicyRequest exposes the ACLs that uploads, copies, PutObjectAcl and
// PutBucketAcl set to policy conditions only after authentication. Other operations
// keep their original request semantics.
func putObjectACLPolicyRequest(r *http.Request, action Action, bucket, object string) (*http.Request, s3err.ErrorCode) {
	switch action {
	case s3_constants.ACTION_WRITE, s3_constants.ACTION_WRITE_ACP, s3_constants.S3_ACTION_PUT_OBJECT_ACL, s3_constants.S3_ACTION_PUT_OBJECT_VERSION_ACL:
	default:
		return r, s3err.ErrNone
	}
	s3Action := ResolveS3Action(r, string(s3_constants.ACTION_WRITE), bucket, object)
	if (object == "" || object == "/") && s3Action != s3_constants.S3_ACTION_PUT_BUCKET_ACL {
		return r, s3err.ErrNone
	}
	switch s3Action {
	case s3_constants.S3_ACTION_PUT_OBJECT_ACL, s3_constants.S3_ACTION_PUT_OBJECT_VERSION_ACL, s3_constants.S3_ACTION_PUT_BUCKET_ACL:
	case s3_constants.S3_ACTION_PUT_OBJECT:
		// The placement-checked mount POST uses the same upload ACLs as PUT.
		if r.Method != http.MethodPut && !(r.Method == http.MethodPost && r.URL.Query().Has(s3_constants.MountSSES3CollectionQuery)) {
			return r, s3err.ErrNone
		}
	case s3_constants.S3_ACTION_CREATE_MULTIPART:
	default:
		return r, s3err.ErrNone
	}
	// Rechecks reuse the normalized internal request, preserving signed original values without false query conflicts.
	if policy_engine.HasOriginalGrantConditions(r) {
		return r, s3err.ErrNone
	}
	policyRequest := r.Clone(r.Context())
	query := parseRequestQuery(r)
	originalGrants := make(map[string][]string)
	for _, header := range []string{s3_constants.AmzCannedAcl, s3_constants.AmzAclFullControl, s3_constants.AmzAclRead, s3_constants.AmzAclReadAcp, s3_constants.AmzAclWrite, s3_constants.AmzAclWriteAcp} {
		value, code := putObjectACLValue(r, query, header)
		if code != s3err.ErrNone {
			return r, code
		}
		if value == "" {
			continue
		}
		if header == s3_constants.AmzCannedAcl {
			policyRequest.Header.Set(header, value)
			continue
		}
		// Preserve only the complete effective list for original-string denies, not individual header lines as separate lists.
		originalGrants["s3:"+strings.ToLower(header)] = []string{value}
		// Policy conditions see the canonical grant list: one comma-separated
		// value covering every persisted grantee, identical for a single line,
		// repeated lines, or a signed query parameter. Sneaking an extra grantee
		// past a StringEquals allow or a StringNotEquals allowlist deny requires
		// changing this value, which a signed request cannot do.
		if _, ok := policy_engine.ParseGrantees(value); !ok {
			return r, s3err.ErrInvalidRequest
		}
		policyRequest.Header.Set(header, policy_engine.CanonicalGrants(value))
	}
	if len(originalGrants) != 0 {
		policyRequest = policy_engine.WithOriginalGrantConditions(policyRequest, originalGrants)
	}
	return policyRequest, s3err.ErrNone
}

// preparePutObjectACL validates and authorizes ACLs before upload or copy data
// is written. The metadata is committed in the same entry as the new object.
func (s3a *S3ApiServer) preparePutObjectACL(r *http.Request, bucket string) (*http.Request, s3err.ErrorCode) {
	metadata, code := s3a.getBucketConfig(bucket)
	if code != s3err.ErrNone {
		return r, code
	}
	if metadata == nil || s3a.iam == nil {
		return r, s3err.ErrInternalError
	}

	aclRequest, canned, custom, code := withEffectiveACLHeaders(r)
	if code != s3err.ErrNone {
		return r, code
	}
	explicit := canned != "" || custom
	accountID := s3a.requestAccountId(r)
	if explicit && s3a.iam.isEnabled() {
		// Setting an ACL during upload or copy also requires s3:PutObjectAcl. Use the
		// unified authorization path so bucket-policy allows and explicit denies
		// retain the same semantics as standalone ACL requests.
		identity, authCode, _ := s3a.iam.authRequestWithAuthType(r.Clone(r.Context()), s3_constants.ACTION_WRITE_ACP)
		if authCode != s3err.ErrNone {
			if authCode == s3err.ErrAccessDenied && identity != nil && identity.Name != s3_constants.AccountAnonymousId {
				_, object := s3_constants.GetBucketAndObject(r)
				glog.Infof("denied %s %q for %q: the request sets an ACL and failed the %s (s3:PutObjectAcl) check", r.Method, bucket+"/"+object, identity.Name, s3_constants.ACTION_WRITE_ACP)
			}
			return r, authCode
		}
		if identity == nil || identity.Account == nil {
			return r, s3err.ErrAccessDenied
		}
		accountID = identity.Account.Id
	}
	if explicit {
		_, object := s3_constants.GetBucketAndObject(r)
		policyRequest, policyCode := putObjectACLPolicyRequest(r, s3_constants.ACTION_WRITE, bucket, object)
		if policyCode != s3err.ErrNone {
			return r, policyCode
		}
		if policyCode = s3a.checkPutObjectACLPolicy(policyRequest, bucket, object); policyCode != s3err.ErrNone {
			return r, policyCode
		}
	}
	return s3a.attachPutObjectACL(r, aclRequest, metadata, accountID, canned, custom)
}

// checkPutObjectACLPolicy applies the bucket policy to an upload ACL, with the tags of
// the object that is stored under the key. The IAM checks read those for some
// conditions only, and not at all with authentication off or for an administrator.
func (s3a *S3ApiServer) checkPutObjectACLPolicy(policyRequest *http.Request, bucket, object string) s3err.ErrorCode {
	var stored map[string][]byte
	if s3a.policyEngine != nil && s3a.policyEngine.HasExistingObjectTagCondition(bucket, policy_engine.PolicyEffectDeny) {
		extended, known := s3a.objectEntryForPolicy(policyRequest, bucket, object)
		if !known {
			return s3err.ErrInternalError
		}
		stored = readObjectEntry(extended)
	}
	for _, action := range []Action{s3_constants.ACTION_WRITE, s3_constants.ACTION_WRITE_ACP} {
		if code, _ := s3a.checkPolicyWithEntry(policyRequest, bucket, object, string(action), "", stored); code != s3err.ErrNone {
			return code
		}
	}
	return s3err.ErrNone
}

// preparePostObjectACL builds the upload ACL from the acl and x-amz-grant-*
// form fields promoted onto the request. PostPolicyBucketHandler has already
// authorized them for the policy signer.
func (s3a *S3ApiServer) preparePostObjectACL(r *http.Request, bucket string) (*http.Request, s3err.ErrorCode) {
	metadata, code := s3a.getBucketConfig(bucket)
	if code != s3err.ErrNone {
		return r, code
	}
	if metadata == nil || s3a.iam == nil {
		return r, s3err.ErrInternalError
	}
	custom := false
	for _, header := range []string{s3_constants.AmzAclFullControl, s3_constants.AmzAclRead, s3_constants.AmzAclReadAcp, s3_constants.AmzAclWrite, s3_constants.AmzAclWriteAcp} {
		if r.Header.Get(header) != "" {
			custom = true
		}
	}
	return s3a.attachPutObjectACL(r, r.Clone(r.Context()), metadata, s3a.requestAccountId(r), r.Header.Get(s3_constants.AmzCannedAcl), custom)
}

func (s3a *S3ApiServer) attachPutObjectACL(r, aclRequest *http.Request, metadata *BucketConfig, accountID, canned string, custom bool) (*http.Request, s3err.ErrorCode) {
	if accountID == "" {
		return r, s3err.ErrAccessDenied
	}
	if canned != "" && custom {
		return r, s3err.ErrCannedAclWithGrants
	}

	bucketOwner := metadata.aclOwner()
	ownership := s3_constants.EffectiveOwnership(metadata.Ownership)
	if ownership == s3_constants.OwnershipBucketOwnerEnforced {
		if metadata.aclsDisabled() {
			if custom || (canned != "" && canned != s3_constants.CannedAclBucketOwnerFullControl) {
				return r, s3err.ErrAccessControlListNotSupported
			}
			aclRequest.Header.Set(s3_constants.AmzCannedAcl, s3_constants.CannedAclPrivate)
		}
		accountID = bucketOwner
	}
	if aclRequest.Header.Get(s3_constants.AmzCannedAcl) == "" && !custom {
		aclRequest.Header.Set(s3_constants.AmzCannedAcl, s3_constants.CannedAclPrivate)
	}
	// Canned grants contain only authenticated writer and recorded bucket-owner
	// IDs. Dynamic IAM/JWT accounts need not exist in the static account directory.
	// Client-supplied custom grantees must still pass directory validation.
	owner, grants, code := ParseAclHeaders(aclRequest, ownership, bucketOwner, accountID, false)
	if code == s3err.ErrNone && custom {
		grants, code = ValidateAndTransferGrants(s3a.iam, grants)
	}
	if code == s3err.ErrNone {
		code = rejectPublicGrants(metadata, grants)
	}
	if code != s3err.ErrNone {
		return r, code
	}
	if custom {
		// Custom upload grants supplement the owner's default full control.
		// Check after email resolution to avoid duplicating an explicit owner
		// grant; the authenticated owner need not be in the static directory.
		ownerFullControl := false
		for _, grant := range grants {
			if grant.Grantee != nil && grant.Grantee.Type != nil &&
				*grant.Grantee.Type == s3_constants.GrantTypeCanonicalUser &&
				grant.Grantee.ID != nil && *grant.Grantee.ID == owner &&
				grant.Permission != nil && *grant.Permission == s3_constants.PermissionFullControl {
				ownerFullControl = true
				break
			}
		}
		if !ownerFullControl {
			grants = append(grants, &s3.Grant{
				Grantee:    &s3.Grantee{Type: &s3_constants.GrantTypeCanonicalUser, ID: &owner},
				Permission: &s3_constants.PermissionFullControl,
			})
		}
		if len(grants) > maxAclGrants {
			return r, s3err.ErrMalformedACL
		}
	}
	entry := &filer_pb.Entry{}
	if code = AssembleEntryWithAcp(entry, owner, grants); code != s3err.ErrNone {
		return r, code
	}
	prepared := putObjectACLMetadata{extended: entry.Extended, grants: grants, canned: canned,
		preserveMountACL: canned == "" && !custom && !metadata.aclsDisabled(),
	}
	return r.WithContext(context.WithValue(r.Context(), putObjectACLContextKey{}, prepared)), s3err.ErrNone
}

// uploadGrants returns the grants that attachPutObjectACL put on r.
func uploadGrants(r *http.Request) []*s3.Grant {
	metadata, _ := r.Context().Value(putObjectACLContextKey{}).(putObjectACLMetadata)
	return metadata.grants
}

// applyPutObjectACL adds prevalidated ownership and grants before CreateEntry.
// Multipart parts do not carry this PutObject context.
func applyPutObjectACL(r *http.Request, entry *filer_pb.Entry) {
	metadata, _ := r.Context().Value(putObjectACLContextKey{}).(putObjectACLMetadata)
	if len(metadata.extended) > 0 && entry.Extended == nil {
		entry.Extended = make(map[string][]byte, len(metadata.extended))
	}
	for key, value := range metadata.extended {
		entry.Extended[key] = value
	}
}
