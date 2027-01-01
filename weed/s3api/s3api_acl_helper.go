package s3api

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strings"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/private/protocol/xml/xmlutil"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

// maxAclGrants is how many grants S3 allows in an ACL. A stored ACL is read
// for every request of its bucket or object, also for anonymous ones.
const maxAclGrants = 100

// maxAclBodyBytes has room for maxAclGrants grants with all their fields.
const maxAclBodyBytes = 64 << 10

type AccountManager interface {
	GetAccountNameById(canonicalId string) string
	GetAccountIdByEmail(email string) string
	GetAccountIdByIdentityName(name string) string
}

// aclOwnerAccountManager recognizes the stored resource owner as a valid
// grantee even if that account is no longer registered, while every other
// unknown account id is still rejected by the wrapped registry lookup.
type aclOwnerAccountManager struct {
	AccountManager
	ownerId string
}

func (m aclOwnerAccountManager) GetAccountNameById(canonicalId string) string {
	name := m.AccountManager.GetAccountNameById(canonicalId)
	if name == "" && canonicalId != "" && canonicalId == m.ownerId {
		return canonicalId
	}
	return name
}

// ExtractAcl extracts the acl from the request body, or from the headers if request body is empty.
// Policies decide on the headers, so a request with both is refused, as in S3.
func ExtractAcl(r *http.Request, accountManager AccountManager, ownership, bucketOwnerId, ownerId, accountId string) (grants []*s3.Grant, errCode s3err.ErrorCode) {
	accountManager = aclOwnerAccountManager{AccountManager: accountManager, ownerId: ownerId}
	r, canned, custom, errCode := withEffectiveACLHeaders(r)
	if errCode != s3err.ErrNone {
		return nil, errCode
	}
	if r.Body != nil && r.Body != http.NoBody {
		defer util_http.CloseRequest(r)

		if canned != "" || custom {
			return nil, s3err.ErrUnexpectedContent
		}

		body, err := readRequestBody(r, maxAclBodyBytes)
		if err != nil {
			return nil, requestBodyErrorCode(err, s3err.ErrInvalidRequest)
		}
		var acp s3.AccessControlPolicy
		err = xmlutil.UnmarshalXML(&acp, newXMLDecoder(body, maxAclGrants), "")
		if err != nil || acp.Owner == nil || acp.Owner.ID == nil {
			return nil, s3err.ErrInvalidRequest
		}

		//owner should present && owner is immutable
		if *acp.Owner.ID != ownerId {
			glog.V(3).Infof("set acl denied! owner account is not consistent, request account id: %s, expect account id: %s", accountId, ownerId)
			return nil, s3err.ErrAccessDenied
		}

		return ValidateAndTransferGrants(accountManager, acp.Grants)
	} else {
		// Canned and default ACLs grant FULL_CONTROL to the resource owner,
		// not the requesting account: an admin updating another account's
		// object must not take over its full-control grant.
		_, grants, errCode = ParseAndValidateAclHeadersOrElseDefault(r, accountManager, ownership, bucketOwnerId, ownerId, true)
		return grants, errCode
	}
}

// ParseAndValidateAclHeadersOrElseDefault will callParseAndValidateAclHeaders to get Grants, if empty, it will return Grant that grant `accountId` with `FullControl` permission
func ParseAndValidateAclHeadersOrElseDefault(r *http.Request, accountManager AccountManager, ownership, bucketOwnerId, accountId string, putAcl bool) (ownerId string, grants []*s3.Grant, errCode s3err.ErrorCode) {
	ownerId, grants, errCode = ParseAndValidateAclHeaders(r, accountManager, ownership, bucketOwnerId, accountId, putAcl)
	if errCode != s3err.ErrNone {
		return
	}
	if len(grants) == 0 {
		//if no acl(both customAcl and cannedAcl) specified, grant accountId(object writer) with full control permission
		grants = append(grants, &s3.Grant{
			Grantee: &s3.Grantee{
				Type: &s3_constants.GrantTypeCanonicalUser,
				ID:   &accountId,
			},
			Permission: &s3_constants.PermissionFullControl,
		})
	}
	return
}

// ParseAndValidateAclHeaders parse and validate acl from header
func ParseAndValidateAclHeaders(r *http.Request, accountManager AccountManager, ownership, bucketOwnerId, accountId string, putAcl bool) (ownerId string, grants []*s3.Grant, errCode s3err.ErrorCode) {
	ownerId, grants, errCode = ParseAclHeaders(r, ownership, bucketOwnerId, accountId, putAcl)
	if errCode != s3err.ErrNone {
		return
	}
	if len(grants) > 0 {
		grants, errCode = ValidateAndTransferGrants(accountManager, grants)
	}
	return
}

// ParseAclHeaders parses the grants of the x-amz-grant-* headers, or else the canned ACL. As in S3,
// a request cannot have both.
func ParseAclHeaders(r *http.Request, ownership, bucketOwnerId, accountId string, putAcl bool) (ownerId string, grants []*s3.Grant, errCode s3err.ErrorCode) {
	errCode = ParseCustomAclHeaders(r, &grants)
	if errCode != s3err.ErrNone {
		return "", nil, errCode
	}
	cannedAcl := r.Header.Get(s3_constants.AmzCannedAcl)
	if len(grants) > 0 && cannedAcl != "" {
		return "", nil, s3err.ErrCannedAclWithGrants
	}
	if len(grants) > 0 || cannedAcl == "" {
		return accountId, grants, s3err.ErrNone
	}

	ownerId, grants, errCode = ParseCannedAclHeader(ownership, bucketOwnerId, accountId, cannedAcl, putAcl)
	if errCode != s3err.ErrNone {
		return "", nil, errCode
	}
	return ownerId, grants, errCode
}

func ParseCustomAclHeaders(r *http.Request, grants *[]*s3.Grant) s3err.ErrorCode {
	customAclHeaders := []string{s3_constants.AmzAclFullControl, s3_constants.AmzAclRead, s3_constants.AmzAclReadAcp, s3_constants.AmzAclWrite, s3_constants.AmzAclWriteAcp}
	var errCode s3err.ErrorCode
	for _, customAclHeader := range customAclHeaders {
		headerValue := strings.Join(r.Header.Values(customAclHeader), ",")
		switch customAclHeader {
		case s3_constants.AmzAclRead:
			errCode = ParseCustomAclHeader(headerValue, s3_constants.PermissionRead, grants)
		case s3_constants.AmzAclWrite:
			errCode = ParseCustomAclHeader(headerValue, s3_constants.PermissionWrite, grants)
		case s3_constants.AmzAclReadAcp:
			errCode = ParseCustomAclHeader(headerValue, s3_constants.PermissionReadAcp, grants)
		case s3_constants.AmzAclWriteAcp:
			errCode = ParseCustomAclHeader(headerValue, s3_constants.PermissionWriteAcp, grants)
		case s3_constants.AmzAclFullControl:
			errCode = ParseCustomAclHeader(headerValue, s3_constants.PermissionFullControl, grants)
		}
		if errCode != s3err.ErrNone {
			return errCode
		}
	}
	return s3err.ErrNone
}

func ParseCustomAclHeader(headerValue, permission string, grants *[]*s3.Grant) s3err.ErrorCode {
	if headerValue == "" {
		return s3err.ErrNone
	}
	pairs, ok := policy_engine.ParseGrantees(headerValue)
	if !ok {
		return s3err.ErrInvalidRequest
	}
	var parsed []*s3.Grant
	for i := range pairs {
		grantee := &s3.Grantee{}
		switch pairs[i][0] {
		case "id":
			grantee.Type, grantee.ID = &s3_constants.GrantTypeCanonicalUser, &pairs[i][1]
		case "emailAddress":
			grantee.Type, grantee.EmailAddress = &s3_constants.GrantTypeAmazonCustomerByEmail, &pairs[i][1]
		case "uri":
			grantee.Type, grantee.URI = &s3_constants.GrantTypeGroup, &pairs[i][1]
		}
		parsed = append(parsed, &s3.Grant{Grantee: grantee, Permission: &permission})
	}
	// Do not leave partially parsed grants behind when any list element fails.
	*grants = append(*grants, parsed...)
	return s3err.ErrNone
}

func ParseCannedAclHeader(bucketOwnership, bucketOwnerId, accountId, cannedAcl string, putAcl bool) (ownerId string, grants []*s3.Grant, err s3err.ErrorCode) {
	err = s3err.ErrNone
	ownerId = accountId

	//objectWrite automatically has full control on current object
	objectWriterFullControl := &s3.Grant{
		Grantee: &s3.Grantee{
			ID:   &accountId,
			Type: &s3_constants.GrantTypeCanonicalUser,
		},
		Permission: &s3_constants.PermissionFullControl,
	}

	switch cannedAcl {
	case s3_constants.CannedAclPrivate:
		grants = append(grants, objectWriterFullControl)
	case s3_constants.CannedAclPublicRead:
		grants = append(grants, objectWriterFullControl)
		grants = append(grants, s3_constants.PublicRead...)
	case s3_constants.CannedAclPublicReadWrite:
		grants = append(grants, objectWriterFullControl)
		grants = append(grants, s3_constants.PublicReadWrite...)
	case s3_constants.CannedAclAuthenticatedRead:
		grants = append(grants, objectWriterFullControl)
		grants = append(grants, s3_constants.AuthenticatedRead...)
	case s3_constants.CannedAclLogDeliveryWrite:
		grants = append(grants, objectWriterFullControl)
		grants = append(grants, s3_constants.LogDeliveryWrite...)
	case s3_constants.CannedAclBucketOwnerRead:
		grants = append(grants, objectWriterFullControl)
		if bucketOwnerId != "" && bucketOwnerId != accountId {
			grants = append(grants,
				&s3.Grant{
					Grantee: &s3.Grantee{
						Type: &s3_constants.GrantTypeCanonicalUser,
						ID:   &bucketOwnerId,
					},
					Permission: &s3_constants.PermissionRead,
				})
		}
	case s3_constants.CannedAclBucketOwnerFullControl:
		if bucketOwnerId != "" {
			// if set ownership to 'BucketOwnerPreferred' when upload object, the bucket owner will be the object owner
			if !putAcl && bucketOwnership == s3_constants.OwnershipBucketOwnerPreferred {
				ownerId = bucketOwnerId
				grants = append(grants,
					&s3.Grant{
						Grantee: &s3.Grantee{
							Type: &s3_constants.GrantTypeCanonicalUser,
							ID:   &bucketOwnerId,
						},
						Permission: &s3_constants.PermissionFullControl,
					})
			} else {
				grants = append(grants, objectWriterFullControl)
				if accountId != bucketOwnerId {
					grants = append(grants,
						&s3.Grant{
							Grantee: &s3.Grantee{
								Type: &s3_constants.GrantTypeCanonicalUser,
								ID:   &bucketOwnerId,
							},
							Permission: &s3_constants.PermissionFullControl,
						})
				}
			}
		}
	case s3_constants.CannedAclAwsExecRead:
		err = s3err.ErrNotImplemented
	default:
		err = s3err.ErrInvalidRequest
	}
	return
}

// ValidateAndTransferGrants validate grant & transfer Email-Grant to Id-Grant.
// Of a grantee it keeps what was validated, not a DisplayName of any length.
func ValidateAndTransferGrants(accountManager AccountManager, grants []*s3.Grant) ([]*s3.Grant, s3err.ErrorCode) {
	if len(grants) > maxAclGrants {
		glog.Warningf("invalid acl! %d grants, more than %d", len(grants), maxAclGrants)
		return nil, s3err.ErrMalformedACL
	}
	var result []*s3.Grant
	for _, grant := range grants {
		grantee := grant.Grantee
		if grantee == nil || grantee.Type == nil {
			glog.Warning("invalid grantee! grantee or granteeType is nil")
			return nil, s3err.ErrInvalidRequest
		}

		switch *grantee.Type {
		case s3_constants.GrantTypeGroup:
			if grantee.URI == nil {
				glog.Warning("invalid group grantee! group URI is nil")
				return nil, s3err.ErrInvalidRequest
			}
			ok := s3_constants.ValidateGroup(*grantee.URI)
			if !ok {
				glog.Warningf("invalid group grantee! group name[%s] is not valid", *grantee.URI)
				return nil, s3err.ErrInvalidRequest
			}
			result = append(result, &s3.Grant{
				Grantee:    &s3.Grantee{Type: grantee.Type, URI: grantee.URI},
				Permission: grant.Permission,
			})
		case s3_constants.GrantTypeCanonicalUser:
			if grantee.ID == nil {
				glog.Warning("invalid canonical grantee! account id is nil")
				return nil, s3err.ErrInvalidRequest
			}
			name := accountManager.GetAccountNameById(*grantee.ID)
			if len(name) == 0 {
				glog.Warningf("invalid canonical grantee! account id[%s] is not exists", *grantee.ID)
				return nil, s3err.ErrInvalidRequest
			}
			result = append(result, &s3.Grant{
				Grantee:    &s3.Grantee{Type: grantee.Type, ID: grantee.ID},
				Permission: grant.Permission,
			})
		case s3_constants.GrantTypeAmazonCustomerByEmail:
			if grantee.EmailAddress == nil {
				glog.Warning("invalid email grantee! email address is nil")
				return nil, s3err.ErrInvalidRequest
			}
			accountId := accountManager.GetAccountIdByEmail(*grantee.EmailAddress)
			if len(accountId) == 0 {
				glog.Warningf("invalid email grantee! email address[%s] is not exists", *grantee.EmailAddress)
				return nil, s3err.ErrInvalidRequest
			}
			result = append(result, &s3.Grant{
				Grantee: &s3.Grantee{
					Type: &s3_constants.GrantTypeCanonicalUser,
					ID:   &accountId,
				},
				Permission: grant.Permission,
			})
		default:
			return nil, s3err.ErrInvalidRequest
		}
	}
	// Permission is an optional member of the Grant type, so a client can omit
	// it or send any string; a grant without a valid permission grants nothing
	// and S3 rejects the ACL as malformed. This runs after the grantee checks
	// so an ACL rejected for its grantees keeps the error it got before.
	for _, grant := range grants {
		if grant.Permission == nil || !s3_constants.ValidatePermission(*grant.Permission) {
			glog.Warningf("invalid grant permission %q", aws.StringValue(grant.Permission))
			return nil, s3err.ErrMalformedACL
		}
	}
	return result, s3err.ErrNone
}

// buildAccessControlList converts stored ACP grants into the XML response form.
// When no grants are stored it falls back to a single full-control grant for the
// owner, matching AWS's default private ACL.
func buildAccessControlList(accountManager AccountManager, grants []*s3.Grant, ownerId, ownerDisplayName string) AccessControlList {
	if len(grants) == 0 {
		return AccessControlList{Grant: []Grant{{
			Grantee: Grantee{
				ID:          ownerId,
				DisplayName: ownerDisplayName,
				Type:        "CanonicalUser",
				XMLXSI:      "CanonicalUser",
				XMLNS:       "http://www.w3.org/2001/XMLSchema-instance",
			},
			Permission: Permission(s3_constants.PermissionFullControl),
		}}}
	}

	var acl AccessControlList
	for _, grant := range grants {
		// Entries written before the permission was validated can hold a
		// grant without one; it grants nothing, so it is not listed.
		if grant == nil || grant.Permission == nil {
			continue
		}
		localGrant := Grant{Permission: Permission(*grant.Permission)}
		if grant.Grantee != nil {
			localGrant.Grantee = Grantee{
				Type:   aws.StringValue(grant.Grantee.Type),
				XMLXSI: aws.StringValue(grant.Grantee.Type),
				XMLNS:  "http://www.w3.org/2001/XMLSchema-instance",
			}
			if grant.Grantee.ID != nil {
				localGrant.Grantee.ID = *grant.Grantee.ID
				localGrant.Grantee.DisplayName = accountManager.GetAccountNameById(*grant.Grantee.ID)
			}
			if grant.Grantee.URI != nil {
				localGrant.Grantee.URI = *grant.Grantee.URI
			}
		}
		acl.Grant = append(acl.Grant, localGrant)
	}
	return acl
}

// grantsOthers reports whether grants give anyone but the owner access, which
// one that an earlier version stored without a permission does not.
func grantsOthers(grants []*s3.Grant, ownerId string) bool {
	return slices.ContainsFunc(grants, func(grant *s3.Grant) bool {
		return grant != nil && grant.Grantee != nil && grant.Permission != nil &&
			(aws.StringValue(grant.Grantee.Type) != s3_constants.GrantTypeCanonicalUser || aws.StringValue(grant.Grantee.ID) != ownerId)
	})
}

// GetAcpGrants return grants parsed from entry
func GetAcpGrants(entryExtended map[string][]byte) []*s3.Grant {
	return parseAclGrants(entryExtended[s3_constants.ExtAmzAclKey])
}

// parseAclGrants reads a stored ACL. One that cannot be read grants nothing,
// and neither does a null in it, nor an ACL with more than maxAclGrants grants,
// which an earlier version stored: it is read on each request, so only up to there.
func parseAclGrants(acpBytes []byte) []*s3.Grant {
	if len(acpBytes) == 0 {
		return nil
	}
	decoder := json.NewDecoder(bytes.NewReader(acpBytes))
	if start, err := decoder.Token(); err != nil || start != json.Delim('[') {
		return nil
	}
	grants := []*s3.Grant{}
	for read := 0; decoder.More(); read++ {
		var grant *s3.Grant
		if read == maxAclGrants || decoder.Decode(&grant) != nil {
			return nil
		}
		if grant != nil {
			grants = append(grants, grant)
		}
	}
	if _, err := decoder.Token(); err != nil {
		return nil
	}
	if _, err := decoder.Token(); err != io.EOF {
		return nil
	}
	return grants
}

// AssembleEntryWithAcp fill entry with owner and grants
func AssembleEntryWithAcp(objectEntry *filer_pb.Entry, objectOwner string, grants []*s3.Grant) s3err.ErrorCode {
	if objectEntry.Extended == nil {
		objectEntry.Extended = make(map[string][]byte)
	}

	if len(objectOwner) > 0 {
		objectEntry.Extended[s3_constants.ExtAmzOwnerKey] = []byte(objectOwner)
	} else {
		delete(objectEntry.Extended, s3_constants.ExtAmzOwnerKey)
	}

	// Without the key an object follows the ACL of its bucket, so no grants are stored as "[]".
	if grants == nil {
		grants = []*s3.Grant{}
	}
	grantsBytes, err := json.Marshal(grants)
	if err != nil {
		glog.Warning("assemble acp to entry:", err)
		return s3err.ErrInvalidRequest
	}
	objectEntry.Extended[s3_constants.ExtAmzAclKey] = grantsBytes

	return s3err.ErrNone
}
