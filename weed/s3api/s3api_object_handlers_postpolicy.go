package s3api

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"math"
	"mime/multipart"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/dustin/go-humanize"
	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3notification"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"golang.org/x/net/http/httpguts"
)

// postObjectUpload is a form upload whose policy is verified, up to its file.
type postObjectUpload struct {
	bucket, object string
	identity       *Identity
	formValues     http.Header
	policyForm     policy.PostPolicyForm
	redirectURL    *url.URL
	file           *multipart.Part
}

// PostPolicyBucketHandler reads the form up to its file, which comes last, and
// checks the policy. Only then the upload takes its slot and its file is read.
func (s3a *S3ApiServer) PostPolicyBucketHandler(w http.ResponseWriter, r *http.Request) {

	// https://docs.aws.amazon.com/AmazonS3/latest/API/sigv4-HTTPPOSTConstructPolicy.html
	// https://docs.aws.amazon.com/AmazonS3/latest/API/sigv4-post-example.html

	bucket := mux.Vars(r)["bucket"]

	glog.V(3).Infof("PostPolicyBucketHandler %s", bucket)

	if refuseForMemoryPressure(w, r, memoryPressureWrite) {
		return
	}
	filePart, formValues, err := readPostPolicyForm(r)
	if err != nil {
		s3err.WriteErrorResponse(w, r, s3err.ErrMalformedPOSTRequest)
		return
	}
	if filePart == nil {
		s3err.WriteErrorResponse(w, r, s3err.ErrPOSTFileRequired)
		return
	}
	if _, sent := formValues["Key"]; !sent {
		s3err.WriteErrorResponseWithMessage(w, r, s3err.ErrInvalidRequest, "Bucket POST must contain a field named 'key'. If it is specified, please check the order of the fields.")
		return
	}
	fileName := filePart.FileName()

	formValues.Set("Bucket", bucket)

	rawObject, fits := postObjectKey(formValues.Get("Key"), fileName)
	if !fits {
		s3err.WriteErrorResponse(w, r, s3err.ErrKeyTooLongError)
		return
	}
	if rawObject != formValues.Get("Key") {
		formValues.Set("Key", rawObject)
	}
	if rawObject == "" || !s3_constants.IsValidObjectKey(rawObject) {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRequest)
		return
	}
	object := s3_constants.NormalizeObjectKey(rawObject)

	var redirectURL *url.URL
	if successRedirect := formValues.Get("success_action_redirect"); successRedirect != "" {
		redirectURL, err = url.Parse(successRedirect)
		if err != nil {
			s3err.WriteErrorResponse(w, r, s3err.ErrMalformedPOSTRequest)
			return
		}
	}

	// Verify policy signature. With auth off there are no keys to check it against, as on the other handlers.
	var identity *Identity
	if s3a.iam.isEnabled() {
		var errCode s3err.ErrorCode
		identity, errCode = s3a.iam.doesPolicySignatureMatch(r.Context(), formValues)
		if errCode != s3err.ErrNone {
			s3err.WriteErrorResponse(w, r, s3a.iam.refineDenialForBucketName(r, identity, errCode))
			return
		}
		if identity != nil {
			r = r.WithContext(recordIdentityInContext(r, identity))
			if identity.Account != nil {
				r.Header.Set(s3_constants.AmzAccountId, identity.Account.Id)
			}
		}
	}

	policyBytes, err := base64.StdEncoding.DecodeString(formValues.Get("Policy"))
	if err != nil {
		s3err.WriteErrorResponse(w, r, s3err.ErrMalformedPOSTRequest)
		return
	}

	// Handle policy if it is set.
	var postPolicyForm policy.PostPolicyForm
	if len(policyBytes) > 0 {

		postPolicyForm, err = policy.ParsePostPolicyForm(string(policyBytes))
		if err != nil {
			s3err.WriteErrorResponse(w, r, s3err.ErrInvalidPolicyDocument)
			return
		}

		// Make sure formValues adhere to policy restrictions.
		if err = policy.CheckPostPolicy(formValues, postPolicyForm); err != nil {
			glog.V(3).Infof("PostPolicy check failed for bucket %s: %v", bucket, err)
			s3err.WriteErrorResponseWithMessage(w, r, s3err.ErrAccessDenied, err.Error())
			return
		}
	}

	upload := &postObjectUpload{
		bucket: bucket, object: object, identity: identity,
		formValues: formValues, policyForm: postPolicyForm, redirectURL: redirectURL, file: filePart,
	}
	s3a.Limit(func(w http.ResponseWriter, r *http.Request) { s3a.storePostObject(w, r, upload) }, s3_constants.ACTION_WRITE)(w, r)
}

func (s3a *S3ApiServer) storePostObject(w http.ResponseWriter, r *http.Request, upload *postObjectUpload) {
	bucket, object, identity, formValues, postPolicyForm := upload.bucket, upload.object, upload.identity, upload.formValues, upload.policyForm

	lengthRange := postPolicyForm.Conditions.ContentLengthRange
	maxSize := int64(math.MaxInt64 - 1)
	if lengthRange.Valid {
		maxSize = min(maxSize, lengthRange.Max)
	}
	spool, fileSize, cleanup, err := filer.SpoolReader(upload.file, postFileMemory, maxSize)
	defer cleanup()
	switch {
	case errors.Is(err, filer.ErrZipTooLarge):
		rejectUnread(w, r, s3err.ErrEntityTooLarge)
		return
	case err != nil:
		s3err.WriteErrorResponse(w, r, s3err.ErrMalformedPOSTRequest)
		return
	case lengthRange.Valid && fileSize < lengthRange.Min:
		s3err.WriteErrorResponse(w, r, s3err.ErrEntityTooSmall)
		return
	}
	fileBody := io.NewSectionReader(spool, 0, fileSize)
	// The chunk buffers get what the file in memory leaves of the charge.
	if charged, ok := util.UploadCharge(r.Context()); ok && fileSize <= postFileMemory {
		r = r.WithContext(util.WithUploadCharge(r.Context(), charged-fileSize))
	}

	// An unsigned form, which passes with auth off, has no s3:authType, like any other unsigned request.
	if formValues.Get("Signature") != "" || formValues.Get("X-Amz-Signature") != "" {
		r = r.WithContext(policy_engine.WithFormUpload(r.Context(), formSignedAt(formValues, postPolicyForm)))
	}

	// Get ContentType from post formData
	// Otherwise from formFile ContentType
	contentType := formValues.Get("Content-Type")
	if contentType == "" && upload.file.FileName() != "" {
		contentType = upload.file.Header.Get("Content-Type")
	}
	r.Header.Set("Content-Type", contentType)

	// acl and x-amz-acl both set the canned ACL; differing values are ambiguous.
	_, hasAcl := formValues["Acl"]
	_, hasAmzAcl := formValues[s3_constants.AmzCannedAcl]
	if hasAcl && hasAmzAcl && formValues.Get("Acl") != formValues.Get(s3_constants.AmzCannedAcl) {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRequest)
		return
	}
	// Forward validated POST form fields to the underlying PUT as headers.
	if errCode := applyPostPolicyFormHeaders(r, formValues); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}
	if !validHeaderValues(r.Header) {
		s3err.WriteErrorResponse(w, r, s3err.ErrMalformedPOSTRequest)
		return
	}

	// Authorize the object like the PUT path, with policies seeing the ACL as PutObject presents it.
	policyReq, errCode := putObjectACLPolicyRequest(objectKeyPolicyRequest(r, http.MethodPut, bucket, object, ""), s3_constants.ACTION_WRITE, bucket, object)
	if errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}
	// The checks at the commit look at the tags again if a policy of the identity does.
	tagUseCtx, _ := policy_engine.WithObjectTagUse(policyReq.Context())
	policyReq = policyReq.WithContext(tagUseCtx)
	if errCode := s3a.iam.AuthorizeObjectWrite(policyReq, identity, bucket, object); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, s3a.iam.refineDenialForBucketName(r, identity, errCode))
		return
	}
	// An acl or x-amz-grant-* form field rides onto the upload as ACL headers,
	// which the PUT path only applies under s3:PutObjectAcl.
	if requestsAcl(r) {
		if errCode := s3a.iam.AuthorizeObjectAclWrite(policyReq, identity, bucket, object); errCode != s3err.ErrNone {
			s3err.WriteErrorResponse(w, r, s3a.iam.refineDenialForBucketName(r, identity, errCode))
			return
		}
	}

	// After the authorization, as the answers tell what the bucket holds.
	if err := s3a.validateTableBucketObjectPath(bucket, object); err != nil {
		s3err.WriteErrorResponse(w, r, s3err.ErrAccessDenied)
		return
	}
	if errCode := s3a.checkVersionFileWrite(bucket, object, "PostPolicyBucketHandler"); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	// Refuse the forwarded fields before a missing bucket is auto-created.
	if errCode := ValidateRequestEncryption(r.Header); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}
	if _, errCode := validatePutHeaders(r); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	if errCode := s3a.checkNewBucket(policyReq, object); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}
	versioningState, err := s3a.getVersioningState(bucket)
	if err != nil {
		if errors.Is(err, filer_pb.ErrNotFound) {
			// Auto-create bucket if it doesn't exist (requires Admin permission)
			if !s3a.handleAutoCreateBucket(w, withPolicyRequest(r, policyReq), bucket, object, "PostPolicyBucketHandler") {
				return
			}
			// Re-fetch versioning state to handle race conditions where
			// another process might have created the bucket with versioning enabled.
			versioningState, err = s3a.getVersioningState(bucket)
		}
		if err != nil {
			glog.Errorf("PostPolicyBucketHandler: versioning state for bucket %s: %v", bucket, err)
			s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
			return
		}
	}
	// The bucket load above brings its policy into the engine.
	if errCode := s3a.recheckTagConditionedPolicyWithLookup(policyReq, bucket, object, "", string(s3_constants.ACTION_WRITE), "PostPolicyBucketHandler"); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}
	if requestsAcl(r) {
		if errCode := s3a.checkPutObjectACLPolicy(policyReq, bucket, object); errCode != s3err.ErrNone {
			s3err.WriteErrorResponse(w, r, errCode)
			return
		}
	}
	r, errCode = s3a.preparePostObjectACL(r, bucket)
	if errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}
	r = withPolicyRequest(r, policyReq)
	objectLockEnabled, err := s3a.isObjectLockEnabled(bucket)
	if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		glog.Errorf("PostPolicyBucketHandler: object lock state for bucket %s: %v", bucket, err)
		s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		return
	}
	if err := s3a.validateObjectLockHeaders(r, bucket, object, objectLockEnabled); err != nil {
		glog.V(2).Infof("PostPolicyBucketHandler: object lock header validation failed for %s/%s: %v", bucket, object, err)
		s3err.WriteErrorResponse(w, r, mapValidationErrorToS3Error(err))
		return
	}

	var etag string
	var versionId string
	var sseMetadata SSEResponseMetadata
	r, commit := withObjectCommit(r)
	// A "dir/" key is stored as PutObject stores it: a marker, except for a body
	// only a versioned write can keep under the key.
	isDirectoryMarker := strings.HasSuffix(object, "/") &&
		(versioningState != s3_constants.VersioningEnabled || fileSize <= maxDirectoryMarkerContentSize)
	switch {
	case isDirectoryMarker:
		var tagSet map[string]string
		if tagSet, errCode = validatePutHeaders(r); errCode == s3err.ErrNone {
			etag, errCode, sseMetadata = s3a.putDirectoryMarker(r, bucket, object, fileBody, tagSet)
		}
	case versioningState == s3_constants.VersioningEnabled:
		versionId, etag, errCode, sseMetadata = s3a.putVersionedObject(r, bucket, object, fileBody, contentType)
	case versioningState == s3_constants.VersioningSuspended:
		etag, errCode, sseMetadata = s3a.putSuspendedVersioningObject(r, bucket, object, fileBody, contentType)
	default:
		filePath := fmt.Sprintf("%s/%s", s3a.bucketDir(bucket), object)
		// Use fileSize, not r.ContentLength: the multipart body inflates ContentLength.
		ttlSec := s3a.lifecycleTTLForObjectWrite(bucket, object, fileSize)
		etag, errCode, sseMetadata = s3a.putToFiler(r, filePath, fileBody, bucket, object, 1, ttlSec, nil, false, "")
	}

	if errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}
	if versionId != "" {
		w.Header().Set("x-amz-version-id", versionId)
	}
	logTsNs, size := commit.noted()
	s3a.publishObjectEvent(r, s3notification.Event{
		Name: s3notification.EventObjectCreatedPost, Bucket: bucket, Key: object,
		Size: size, ETag: etag, VersionID: versionId, LogTsNs: logTsNs,
	})

	if redirectURL := upload.redirectURL; redirectURL != nil {
		redirectURL.RawQuery = getRedirectPostRawQuery(redirectURL.RawQuery, bucket, object, etag)
		w.Header().Set("Location", redirectURL.String())
		s3err.WriteEmptyResponse(w, r, http.StatusSeeOther)
		return
	}

	setEtag(w, etag)
	// Include SSE response headers (important for bucket-default encryption)
	s3a.setSSEResponseHeaders(w, r, sseMetadata)

	location := fmt.Sprintf("%s://%s/", getRequestScheme(r), r.Host)
	if !routedByVirtualHost(r) {
		location += url.PathEscape(bucket) + "/"
	}
	location += urlPathEscape(object)
	w.Header().Set("Location", location)

	// Decide what http response to send depending on success_action_status parameter
	switch formValues.Get("success_action_status") {
	case "201":
		resp := PostResponse{
			Bucket:   bucket,
			Key:      object,
			ETag:     `"` + etag + `"`,
			Location: location,
		}
		s3err.WriteXMLResponse(w, r, http.StatusCreated, resp)
		s3err.PostLog(r, http.StatusCreated, s3err.ErrNone)
	case "200":
		s3err.WriteEmptyResponse(w, r, http.StatusOK)
	case "204":
		s3err.WriteEmptyResponse(w, r, http.StatusNoContent)
	default:
		s3err.WriteEmptyResponse(w, r, http.StatusNoContent)
	}

}

// routedByVirtualHost reports whether the router took the bucket from the host.
func routedByVirtualHost(r *http.Request) bool {
	route := mux.CurrentRoute(r)
	if route == nil {
		return false
	}
	host, err := route.GetHostTemplate()
	return err == nil && strings.Contains(host, "{bucket")
}

// postPolicyReservedFormFields are multipart form fields that are part of the
// POST Object auth/policy mechanism (or handled explicitly elsewhere in the
// handler) and must not be forwarded to the upload as HTTP headers. Keys are
// already run through http.CanonicalHeaderKey before lookup.
var postPolicyReservedFormFields = map[string]struct{}{
	// POST policy signature (V2)
	"Policy":         {},
	"Signature":      {},
	"Awsaccesskeyid": {},
	// POST policy signature (V4)
	"X-Amz-Signature":      {},
	"X-Amz-Credential":     {},
	"X-Amz-Algorithm":      {},
	"X-Amz-Date":           {},
	"X-Amz-Security-Token": {},
	// Target descriptors
	"Key":    {},
	"File":   {},
	"Bucket": {},
	// Success actions (handled elsewhere in the handler)
	"Success_action_redirect": {},
	"Success_action_status":   {},
	"Redirect":                {},
	// Content-Type is resolved separately above (from form or file part)
	"Content-Type": {},
}

// applyPostPolicyFormHeaders forwards validated POST Object form fields to the
// request headers so they are applied to the resulting PUT. Reserved fields
// that are part of the POST policy mechanism itself (signature, key, etc.) are
// skipped. The acl form field is translated to the X-Amz-Acl header to match
// how AWS promotes the form value to the underlying PUT. The tagging form field
// is an XML tag set and becomes the X-Amz-Tagging header.
func applyPostPolicyFormHeaders(r *http.Request, formValues http.Header) s3err.ErrorCode {
	// The policy signs form fields only, so object settings come from the form.
	for k := range r.Header {
		if ck := http.CanonicalHeaderKey(k); strings.HasPrefix(ck, "X-Amz-") || slices.Contains(postObjectHeaders, ck) || ck == "Response-Content-Disposition" {
			delete(r.Header, k)
		}
	}
	for k := range formValues {
		if _, reserved := postPolicyReservedFormFields[k]; reserved {
			continue
		}
		switch {
		case k == "Acl":
			r.Header.Set(s3_constants.AmzCannedAcl, formValues.Get(k))
		case strings.HasPrefix(k, "X-Amz-Copy-Source"):
			// A POST stores the file field and never copies, so policies must not see a copy.
		case slices.Contains(postObjectHeaders, k), strings.HasPrefix(k, "X-Amz-"):
			r.Header.Set(k, formValues.Get(k))
		}
	}
	if _, sent := formValues["Tagging"]; sent {
		// An empty tagging field is an empty tag set.
		tags := url.Values{}
		if value := formValues.Get("Tagging"); value != "" {
			tagging := &Tagging{}
			if err := unmarshalXML([]byte(value), tagging); err != nil {
				return s3err.ErrMalformedXML
			}
			// Add keeps a repeated key, which the upload then rejects.
			for _, tag := range tagging.TagSet.Tag {
				tags.Add(tag.Key, tag.Value)
			}
		}
		// tagging and x-amz-tagging both set the tags; differing sets are ambiguous.
		if _, sent := r.Header[s3_constants.AmzObjectTagging]; sent {
			if headerTags, err := url.ParseQuery(r.Header.Get(s3_constants.AmzObjectTagging)); err != nil || headerTags.Encode() != tags.Encode() {
				return s3err.ErrInvalidRequest
			}
		}
		r.Header.Set(s3_constants.AmzObjectTagging, tags.Encode())
	}
	return s3err.ErrNone
}

// postObjectHeaders are the standard headers the upload stores on the object.
var postObjectHeaders = []string{"Cache-Control", "Expires", "Content-Disposition", "Content-Encoding", "Content-Language"}

// validHeaderValues rejects form fields that a real PUT could not send: values
// with control characters would corrupt the volume upload framing, and a name
// can turn into that of another header once it is in lower case.
func validHeaderValues(h http.Header) bool {
	for name, values := range h {
		if !httpguts.ValidHeaderFieldName(name) {
			return false
		}
		for _, v := range values {
			if !httpguts.ValidHeaderFieldValue(v) {
				return false
			}
		}
	}
	return true
}

var postAclHeaders = []string{s3_constants.AmzCannedAcl, s3_constants.AmzAclFullControl, s3_constants.AmzAclRead, s3_constants.AmzAclReadAcp, s3_constants.AmzAclWrite, s3_constants.AmzAclWriteAcp}

// requestsAcl reports whether the headers, or the form fields promoted to them, set an ACL.
func requestsAcl(r *http.Request) bool {
	for _, header := range postAclHeaders {
		if r.Header.Get(header) != "" {
			return true
		}
	}
	return false
}

// readPostPolicyForm reads the fields of a form up to its file, which it returns
// unread, or nil without one. As in S3, fields behind the file do not count.
func readPostPolicyForm(r *http.Request) (filePart *multipart.Part, formValues http.Header, err error) {
	// A shallow copy, so that r keeps the body that an error response drains.
	limited := r.WithContext(r.Context())
	fields := &io.LimitedReader{R: r.Body, N: maxPostFieldsSize}
	limited.Body = io.NopCloser(fields)
	reader, err := limited.MultipartReader()
	if err != nil {
		return nil, nil, err
	}
	formValues = make(http.Header)
	for {
		part, err := reader.NextPart()
		if err == io.EOF {
			return nil, formValues, nil
		}
		if err != nil {
			return nil, nil, err
		}
		// A part is a field by its name, whether or not it carries a filename.
		switch name := http.CanonicalHeaderKey(part.FormName()); name {
		case "":
		case "File":
			fields.N = math.MaxInt64
			return part, formValues, nil
		default:
			value, err := io.ReadAll(part)
			if err != nil {
				return nil, nil, err
			}
			formValues[name] = append(formValues[name], string(value))
		}
	}
}

const (
	// maxPostFieldsSize bounds the form up to its file, which is kept in memory
	// before the signature is checked. Go reads request headers up to this size, too.
	maxPostFieldsSize = int64(1 * humanize.MiByte)
	// postFileMemory is how much of the file is kept in memory. A larger one goes
	// to a temp file.
	postFileMemory = int64(5 * humanize.MiByte)
)

// postObjectKey puts fileName in the place of each ${filename} in key, unless
// that makes the key longer than one can be.
func postObjectKey(key, fileName string) (object string, fits bool) {
	const variable = "${filename}"
	size := int64(len(key))
	if fileName != "" {
		size += int64(strings.Count(key, variable)) * int64(len(fileName)-len(variable))
	}
	if size > s3_constants.MaxS3ObjectKeyLength {
		return "", false
	}
	if fileName != "" {
		key = strings.ReplaceAll(key, variable, fileName)
	}
	return key, true
}

// isFormUpload tells a form upload by what its route matches.
func isFormUpload(r *http.Request) bool {
	return r.Method == http.MethodPost && strings.HasPrefix(r.Header.Get("Content-Type"), "multipart/form-data")
}

// formUploadCharge is util.GatewayUploadCharge for a form: what is kept of its file
// in memory, and the chunk buffers.
func formUploadCharge(declared, chunk, limit int64) int64 {
	charge := min(util.CountedUploadSize(declared, postFileMemory), postFileMemory) + util.GatewayUploadCharge(declared, chunk, 0)
	if limit > 0 {
		charge = min(charge, max(limit/2, 1))
	}
	return charge
}

// getRedirectPostRawQuery appends bucket, key and etag to the
// success_action_redirect URL's own query, as AWS S3 does.
func getRedirectPostRawQuery(rawQuery, bucket, key, etag string) string {
	redirectValues := make(url.Values)
	redirectValues.Set("bucket", bucket)
	redirectValues.Set("key", key)
	redirectValues.Set("etag", "\""+etag+"\"")
	if rawQuery == "" {
		return redirectValues.Encode()
	}
	return rawQuery + "&" + redirectValues.Encode()
}

// formSignedAt returns when a form was signed, or zero for signature V2, which does not
// tell. The date field is as the signer had it only if the signed policy has it, too.
// Otherwise it is the day of the signing key, which the signature proves.
func formSignedAt(formValues http.Header, form policy.PostPolicyForm) time.Time {
	if _, v2 := formValues["Signature"]; v2 {
		return time.Time{}
	}
	for _, condition := range form.Conditions.Policies {
		if condition.Operator == "eq" && strings.EqualFold(condition.Key, "$x-amz-date") {
			if signedAt, err := time.Parse(iso8601Format, condition.Value); err == nil {
				return signedAt
			}
		}
	}
	credential, _ := parseCredentialHeader("Credential=" + formValues.Get("X-Amz-Credential"))
	return credential.scope.date
}

// Check to see if Policy is signed correctly, returning the signing identity.
// The verified form's access key is recorded in ctx's identity holder.
// Write authorization happens later in the handler via AuthorizeObjectWrite,
// which evaluates the identity's attached IAM policies, session policies, and
// the bucket policy against the real object key; gating here on the legacy
// Actions projection would deny identities those mechanisms allow.
func (iam *IdentityAccessManagement) doesPolicySignatureMatch(ctx context.Context, formValues http.Header) (*Identity, s3err.ErrorCode) {
	// For SignV2 - Signature field will be valid
	if _, ok := formValues["Signature"]; ok {
		return iam.doesPolicySignatureV2Match(ctx, formValues)
	}
	return iam.doesPolicySignatureV4Match(ctx, formValues)
}
