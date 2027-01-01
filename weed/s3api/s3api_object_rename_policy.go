package s3api

import (
	"encoding/json"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/s3"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// authorizeRenamedObject decides on the destination of a rename as on a PUT
// that stores entry there, with the ACL, the encryption, the storage class, the
// metadata and the tags that entry has. replaced is what the destination holds,
// if anything.
func (s3a *S3ApiServer) authorizeRenamedObject(r *http.Request, bucket, dstObject string, entry, replaced *filer_pb.Entry) s3err.ErrorCode {
	if s3a.iam == nil {
		return s3err.ErrNone
	}
	config, errCode := s3a.getBucketConfig(bucket)
	if errCode != s3err.ErrNone {
		return errCode
	}

	put := objectKeyPolicyRequest(r, http.MethodPut, bucket, dstObject, "")
	put = put.WithContext(policy_engine.WithExistingObjectTags(put.Context(), readObjectEntry(replaced.GetExtended())))
	// A rename stores none of its own headers, but this PUT would.
	used := policy_engine.UsedHeaders(r)
	put.Header = r.Header.Clone()
	maps.DeleteFunc(put.Header, func(name string, _ []string) bool {
		name = strings.ToLower(name)
		return strings.HasPrefix(name, "x-amz-") && !used(name)
	})
	s3a.addStoredObjectHeaders(put.Header, entry, config.aclOwner())
	setsACL := requestsAcl(put)

	if s3a.iam.isEnabled() {
		identity, _ := s3_constants.GetIdentityFromContext(r).(*Identity)
		if identity == nil {
			return s3err.ErrAccessDenied
		}
		if errCode := s3a.iam.authorizeRequest(put, identity, s3_constants.ACTION_WRITE); errCode != s3err.ErrNone {
			return errCode
		}
		if setsACL {
			if errCode := s3a.iam.authorizeRequest(put, identity, s3_constants.ACTION_WRITE_ACP); errCode != s3err.ErrNone {
				return errCode
			}
		}
	}
	// The bucket policy also counts with authentication off, as for a PUT.
	if errCode, _ := s3a.checkPolicyWithEntry(put, bucket, dstObject, string(s3_constants.ACTION_WRITE), "", readObjectEntry(replaced.GetExtended())); errCode != s3err.ErrNone {
		return errCode
	}
	if setsACL {
		return s3a.checkPutObjectACLPolicy(put, bucket, dstObject)
	}
	return s3err.ErrNone
}

// addStoredObjectHeaders sets the headers of a PUT that stores an object like entry.
func (s3a *S3ApiServer) addStoredObjectHeaders(header http.Header, entry *filer_pb.Entry, bucketOwner string) {
	maps.Copy(header, storedACLHeaders(entry.GetExtended(), bucketOwner))
	tags := url.Values{}
	for key, value := range entry.GetExtended() {
		if tag, found := strings.CutPrefix(key, S3TAG_PREFIX); found {
			tags.Set(tag, string(value))
		} else if hasPrefixFold(key, s3_constants.AmzUserMetaPrefix) || strings.EqualFold(key, s3_constants.AmzStorageClass) ||
			strings.EqualFold(key, "X-Amz-Website-Redirect-Location") {
			header.Set(key, string(value))
		}
	}
	if len(tags) > 0 {
		header.Set(s3_constants.AmzObjectTagging, tags.Encode())
	}
	switch s3a.detectPrimarySSEType(entry) {
	case s3_constants.SSETypeC:
		header.Set(s3_constants.AmzServerSideEncryptionCustomerAlgorithm, s3_constants.SSEAlgorithmAES256)
	case s3_constants.SSETypeKMS:
		header.Set(s3_constants.AmzServerSideEncryption, s3_constants.SSEAlgorithmKMS)
		key := deserializeEntrySSEKMSKey(entry.GetExtended())
		for _, chunk := range entry.GetChunks() {
			if key != nil {
				break
			}
			if chunk.GetSseType() == filer_pb.SSEType_SSE_KMS {
				key, _ = resolveChunkSSEKMSKey(chunk, nil)
			}
		}
		if key != nil && key.KeyID != "" {
			header.Set(s3_constants.AmzServerSideEncryptionAwsKmsKeyId, key.KeyID)
		}
	case s3_constants.SSETypeS3:
		header.Set(s3_constants.AmzServerSideEncryption, s3_constants.SSEAlgorithmAES256)
	}
}

// storedACLHeaders returns the headers that give an object the stored ACL: a
// canned one where there is one, else a header for each permission. An object
// that is shared with nobody needs none.
func storedACLHeaders(extended map[string][]byte, bucketOwner string) http.Header {
	owner := string(extended[s3_constants.ExtAmzOwnerKey])
	stored := grantHeaders(GetAcpGrants(extended), owner)
	if len(stored) == 0 {
		return stored
	}
	for _, canned := range []string{
		s3_constants.CannedAclPublicRead, s3_constants.CannedAclPublicReadWrite, s3_constants.CannedAclAuthenticatedRead,
		s3_constants.CannedAclLogDeliveryWrite, s3_constants.CannedAclBucketOwnerRead, s3_constants.CannedAclBucketOwnerFullControl,
	} {
		_, grants, errCode := ParseCannedAclHeader("", bucketOwner, owner, canned, false)
		if errCode == s3err.ErrNone && maps.EqualFunc(grantHeaders(grants, owner), stored, slices.Equal) {
			header := http.Header{}
			header.Set(s3_constants.AmzCannedAcl, canned)
			return header
		}
	}
	return stored
}

// grantHeaders writes the grants to others than the owner as x-amz-grant-*
// headers, in an order that does not depend on theirs.
func grantHeaders(grants []*s3.Grant, owner string) http.Header {
	names := map[string]string{
		s3_constants.PermissionFullControl: s3_constants.AmzAclFullControl,
		s3_constants.PermissionRead:        s3_constants.AmzAclRead,
		s3_constants.PermissionWrite:       s3_constants.AmzAclWrite,
		s3_constants.PermissionReadAcp:     s3_constants.AmzAclReadAcp,
		s3_constants.PermissionWriteAcp:    s3_constants.AmzAclWriteAcp,
	}
	grantees := map[string][]string{}
	for _, grant := range grants {
		if grant.Grantee == nil {
			continue
		}
		kind, value := "id", aws.StringValue(grant.Grantee.ID)
		switch aws.StringValue(grant.Grantee.Type) {
		case s3_constants.GrantTypeGroup:
			kind, value = "uri", aws.StringValue(grant.Grantee.URI)
		case s3_constants.GrantTypeAmazonCustomerByEmail:
			kind, value = "emailAddress", aws.StringValue(grant.Grantee.EmailAddress)
		}
		name := names[aws.StringValue(grant.Permission)]
		if name == "" || value == "" || kind == "id" && value == owner {
			continue
		}
		quoted, _ := json.Marshal(value)
		grantees[name] = append(grantees[name], kind+"="+string(quoted))
	}
	header := http.Header{}
	for name, list := range grantees {
		slices.Sort(list)
		header.Set(name, strings.Join(slices.Compact(list), ","))
	}
	return header
}
