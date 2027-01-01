/*
 * The following code tries to reverse engineer the Amazon S3 APIs,
 * and is mostly copied from minio implementation.
 */

// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
// implied. See the License for the specific language governing
// permissions and limitations under the License.

package s3api

import (
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/sha1"
	"crypto/subtle"
	"encoding/base64"
	"net/http"
	"net/mail"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// Query keys covered by a signature V2, in byte order. Every subresource that
// selects an operation must be listed, or a signature issued for one operation
// also authorizes the others.
var resourceList = []string{
	"accelerate",
	"acl",
	"analytics",
	"annotation",
	"attributes",
	"cors",
	"default-storage-class",
	"delete",
	"encryption",
	"extract",
	"intelligent-tiering",
	"inventory",
	"legal-hold",
	"lifecycle",
	"location",
	"logging",
	"metrics",
	"notification",
	"object-lock",
	"ownershipControls",
	"part",
	"partNumber",
	"policy",
	"policyStatus",
	"publicAccessBlock",
	"renameObject",
	"replication",
	"requestPayment",
	"response-cache-control",
	"response-content-disposition",
	"response-content-encoding",
	"response-content-language",
	"response-content-type",
	"response-expires",
	"restore",
	"retention",
	"seaweedfs-quota",
	"select",
	"tagging",
	"torrent",
	"uploadId",
	"uploads",
	"versionId",
	"versioning",
	"versions",
	"website",
	s3_constants.MountSSES3CollectionQuery,
}

// Verify if request has AWS Signature Version '2'.
// SigV2 signs with HMAC-SHA1, so it is refused under fips140=only.
func (iam *IdentityAccessManagement) isReqAuthenticatedV2(r *http.Request) (*Identity, s3err.ErrorCode) {
	if fips140Enforced() {
		return nil, s3err.ErrSignatureVersionNotSupported
	}
	// Signature V2 covers no headers but x-amz-*, so this one is not the signer's.
	if r.Header.Get(s3_constants.SeaweedFSExtract) != "" {
		return nil, s3err.ErrSignatureDoesNotMatch
	}
	var identity *Identity
	var errCode s3err.ErrorCode
	if isRequestSignatureV2(r) {
		identity, errCode = iam.doesSignV2Match(r)
	} else {
		identity, errCode = iam.doesPresignV2SignatureMatch(r)
	}
	if errCode != s3err.ErrNone {
		return identity, errCode
	}
	// V2 signs this hash and Content-MD5 whenever they are sent.
	hashedPayload := payloadHashHeader(r)
	if hashedPayload == unsignedPayload && r.Header.Get("Content-Md5") == "" {
		s3_constants.RecordUnsignedBody(r.Context())
	}
	return identity, bindSignedPayload(r, hashedPayload)
}

// doesPolicySignatureV2Match verifies a SigV2 POST policy signature. It signs
// with HMAC-SHA1, so it is refused under fips140=only.
func (iam *IdentityAccessManagement) doesPolicySignatureV2Match(ctx context.Context, formValues http.Header) (*Identity, s3err.ErrorCode) {
	if fips140Enforced() {
		return nil, s3err.ErrSignatureVersionNotSupported
	}

	accessKey := formValues.Get("AWSAccessKeyId")
	if accessKey == "" {
		return nil, s3err.ErrMissingFields
	}

	identity, cred, found := iam.lookupByAccessKey(accessKey)
	if !found {
		// Log detailed error information for InvalidAccessKeyId (V2 POST)
		iam.m.RLock()
		availableKeyCount := len(iam.accessKeyIdent)
		iam.m.RUnlock()

		glog.Warningf("InvalidAccessKeyId (V2 POST): attempted key '%s' not found. Available keys: %d, Auth enabled: %v",
			accessKey, availableKeyCount, iam.isAuthEnabled)

		return nil, s3err.ErrInvalidAccessKeyID
	}

	// Check service account expiration
	if cred.isCredentialExpired() {
		glog.V(2).Infof("Service account credential %s has expired (expiration: %d, now: %d)",
			accessKey, cred.Expiration, time.Now().Unix())
		return nil, s3err.ErrAccessDenied
	}

	policy := formValues.Get("Policy")
	if policy == "" {
		return nil, s3err.ErrMissingFields
	}

	signature := formValues.Get("Signature")
	if signature == "" {
		return nil, s3err.ErrMissingFields
	}

	if !compareSignatureV2(signature, calculateSignatureV2(policy, cred.SecretKey)) {
		return nil, s3err.ErrSignatureDoesNotMatch
	}
	s3_constants.RecordAccessKeyId(ctx, cred.AccessKey)
	s3_constants.RecordStoredAccessKeyId(ctx, cred.AccessKey, cred.SecretKey)
	return identity, s3err.ErrNone
}

// doesSignV2Match - Verify authorization header with calculated header in accordance with
//   - http://docs.aws.amazon.com/AmazonS3/latest/dev/auth-request-sig-v2.html
//
// returns ErrNone if the signature matches.
func (iam *IdentityAccessManagement) doesSignV2Match(r *http.Request) (*Identity, s3err.ErrorCode) {
	v2Auth := r.Header.Get("Authorization")
	accessKey, errCode := validateV2AuthHeader(v2Auth)
	if errCode != s3err.ErrNone {
		return nil, errCode
	}
	if errCode := checkDateV2(r.Header); errCode != s3err.ErrNone {
		return nil, errCode
	}

	identity, cred, stored, errCode := iam.credentialV2(r, accessKey, "signed")
	if errCode != s3err.ErrNone {
		return nil, errCode
	}

	resource, errCode := iam.encodedResourceV2(r)
	if errCode != s3err.ErrNone {
		return nil, errCode
	}
	signature := v2Auth[strings.LastIndex(v2Auth, ":")+1:]
	if !matchesResourceV2(r, resource, func(resource string) bool {
		expectedAuth := signatureV2(cred, r.Method, resource, r.URL.Query().Encode(), r.Header)
		return compareSignatureV2(signature, expectedAuth[strings.LastIndex(expectedAuth, ":")+1:])
	}) {
		return nil, s3err.ErrSignatureDoesNotMatch
	}
	recordCredentialV2(r.Context(), cred, stored)
	return identity, s3err.ErrNone
}

// doesPresignV2SignatureMatch - Verify query headers with calculated header in accordance with
//   - http://docs.aws.amazon.com/AmazonS3/latest/dev/auth-request-sig-v2.html
//
// returns ErrNone if the signature matches.
func (iam *IdentityAccessManagement) doesPresignV2SignatureMatch(r *http.Request) (*Identity, s3err.ErrorCode) {
	query := r.URL.Query()
	expires := query.Get("Expires")
	if expires == "" {
		return nil, s3err.ErrMissingFields
	}

	expireTimestamp, err := strconv.ParseInt(expires, 10, 64)
	if err != nil {
		return nil, s3err.ErrMalformedExpires
	}

	if time.Unix(expireTimestamp, 0).Before(time.Now().UTC()) {
		return nil, s3err.ErrExpiredPresignRequest
	}

	accessKey := query.Get("AWSAccessKeyId")
	if accessKey == "" {
		glog.Warningf("InvalidAccessKeyId (V2 presigned): empty access key in request")
		return nil, s3err.ErrInvalidAccessKeyID
	}

	signature := query.Get("Signature")
	if signature == "" {
		return nil, s3err.ErrMissingFields
	}

	identity, cred, stored, errCode := iam.credentialV2(r, accessKey, "presigned")
	if errCode != s3err.ErrNone {
		return nil, errCode
	}

	resource, errCode := iam.encodedResourceV2(r)
	if errCode != s3err.ErrNone {
		return nil, errCode
	}
	if !matchesResourceV2(r, resource, func(resource string) bool {
		return compareSignatureV2(signature, preSignatureV2(cred, r.Method, resource, r.URL.Query().Encode(), r.Header, expires))
	}) {
		return nil, s3err.ErrSignatureDoesNotMatch
	}
	recordCredentialV2(r.Context(), cred, stored)
	return identity, s3err.ErrNone
}

// recordCredentialV2 keeps what verified the request for those who vend
// credentials from it: a session ends when it does, and only a configured key
// is one the identity store knows.
func recordCredentialV2(ctx context.Context, cred *Credential, stored bool) {
	s3_constants.RecordAccessKeyId(ctx, cred.AccessKey)
	s3_constants.RecordCredentialExpiration(ctx, cred.Expiration)
	if stored {
		s3_constants.RecordStoredAccessKeyId(ctx, cred.AccessKey, cred.SecretKey)
	}
}

// credentialV2 finds the credential a V2 signature names: a configured one, or
// the temporary one that the request's session token carries. kind says where
// the signature was, for the log. stored reports a configured credential.
func (iam *IdentityAccessManagement) credentialV2(r *http.Request, accessKey, kind string) (_ *Identity, _ *Credential, stored bool, _ s3err.ErrorCode) {
	// boto3 writes the query parameter in lower case
	token := cmp.Or(extractSessionToken(r), r.URL.Query().Get("x-amz-security-token"))
	identity, cred, found, errCode := iam.lookupSessionOrStoredKey(r, token, accessKey)
	if errCode != s3err.ErrNone {
		return nil, nil, false, errCode
	}
	if found {
		// Check service account expiration
		if cred.isCredentialExpired() {
			glog.V(2).Infof("Service account credential %s has expired (expiration: %d, now: %d)",
				accessKey, cred.Expiration, time.Now().Unix())
			return nil, nil, false, s3err.ErrAccessDenied
		}
		if extractSessionToken(r) != "" {
			// It adds nothing the signature does not prove, as with V4.
			*r = *r.WithContext(s3_constants.IgnoreSessionTokenInContext(r.Context()))
		}
		return identity, cred, true, s3err.ErrNone
	}
	if token != "" {
		// Signature V2 signs the x-amz- parameters of a presigned URL as the
		// headers they stand for, and authorization reads the token there.
		r.Header.Set("X-Amz-Security-Token", token)
		return identity, cred, false, s3err.ErrNone
	}

	iam.m.RLock()
	availableKeyCount := len(iam.accessKeyIdent)
	iam.m.RUnlock()

	glog.Warningf("InvalidAccessKeyId (V2 %s): attempted key '%s' not found. Available keys: %d, Auth enabled: %v",
		kind, accessKey, availableKeyCount, iam.isAuthEnabled)

	return nil, nil, false, s3err.ErrInvalidAccessKeyID
}

// matchesResourceV2 reports whether the request's signature matches for resource.
// The bucket of a path "/bucket" may also be signed as "/bucket/", as boto3 does.
func matchesResourceV2(r *http.Request, resource string, matches func(resource string) bool) bool {
	for key, values := range r.URL.Query() {
		if strings.HasPrefix(key, responseOverridePrefix) && slices.Contains(resourceList, key) && slices.ContainsFunc(values, holdsSignedKeyV2) {
			return false
		}
	}
	bucketOnly := len(resource) > 1 && strings.LastIndex(resource, "/") == 0 && !strings.Contains(strings.TrimPrefix(r.URL.Path, "/"), "/")
	return matches(resource) || bucketOnly && matches(resource+"/")
}

// holdsSignedKeyV2 reports whether a response override reads as a further signed key
// once it is signed without its escapes, as "x&versionId=1" does. It would pass for
// the two keys.
func holdsSignedKeyV2(value string) bool {
	return slices.ContainsFunc(strings.Split(value, "&")[1:], func(further string) bool {
		key, _, _ := strings.Cut(further, "=")
		return slices.Contains(resourceList, key)
	})
}

// encodedResourceV2 returns the request path with the virtual-hosted bucket
// prefixed, as signature V2 signs it.
func (iam *IdentityAccessManagement) encodedResourceV2(r *http.Request) (string, s3err.ErrorCode) {
	bucket, ok := bucketFromVirtualHost(r.Host, iam.hostNamesOf(r).domains)
	if ok != isVirtualHostRoute(r) {
		return "", s3err.ErrAccessDenied
	}
	if !ok {
		return r.URL.EscapedPath(), s3err.ErrNone
	}
	if routedBucket, _ := s3_constants.GetBucketAndObject(r); routedBucket != "" && routedBucket != bucket {
		return "", s3err.ErrAccessDenied
	}
	return "/" + bucket + r.URL.EscapedPath(), s3err.ErrNone
}

// validateV2AuthHeader validates AWS Signature Version '2' authentication header.
func validateV2AuthHeader(v2Auth string) (accessKey string, errCode s3err.ErrorCode) {
	if v2Auth == "" {
		return "", s3err.ErrAuthHeaderEmpty
	}

	// Signature V2 authorization header format:
	// Authorization: AWS AKIAIOSFODNN7EXAMPLE:frJIUN8DYpKDtOLCwo//yllqDzg=
	const signV2AlgorithmPrefix = signV2Algorithm + " "
	if !strings.HasPrefix(v2Auth, signV2AlgorithmPrefix) {
		return "", s3err.ErrSignatureVersionNotSupported
	}

	// Strip off the Algorithm prefix.
	v2Auth = v2Auth[len(signV2Algorithm)+1:]
	authFields := strings.Split(v2Auth, ":")
	if len(authFields) != 2 {
		return "", s3err.ErrMissingFields
	}

	// The first field is Access Key ID.
	if authFields[0] == "" {
		return "", s3err.ErrInvalidAccessKeyID
	}

	// The second field is signature.
	if authFields[1] == "" {
		return "", s3err.ErrMissingFields
	}

	return authFields[0], s3err.ErrNone
}

// checkDateV2 refuses a request whose signed time stamp is missing, unreadable
// or too far from the server's time. x-amz-date wins over Date even when it is
// empty, as AWS refuses that request.
func checkDateV2(headers http.Header) s3err.ErrorCode {
	date := headers.Get("Date")
	if amzDate := headers.Values("x-amz-date"); len(amzDate) > 0 {
		date = amzDate[0]
	}
	if date == "" {
		return s3err.ErrMissingDateHeader
	}
	signedAt, err := http.ParseTime(date)
	if err != nil {
		signedAt, err = mail.ParseDate(date) // RFC 2822, with a numeric zone
	}
	if err != nil {
		signedAt, err = time.Parse(iso8601Format, date)
	}
	if err != nil || endsInLocalZone(date) || signedAt.Before(time.Unix(0, 0)) {
		return s3err.ErrMissingDateHeader
	}
	return checkClockSkew(signedAt)
}

// endsInLocalZone reports whether date names its zone and that is not UTC. Go
// takes an abbreviation such as PST for UTC unless the server is in that zone,
// so the time it reads can be hours off.
func endsInLocalZone(date string) bool {
	date, _, _ = strings.Cut(date, "(") // RFC 2822 allows a comment after the zone
	date = strings.TrimSpace(date)
	switch zone := date[strings.LastIndexAny(date, " \t")+1:]; zone {
	case "", "GMT", "UTC", "UT":
		return false
	default:
		return zone[0] >= 'A' && zone[0] <= 'Z'
	}
}

// signatureV2 - calculates signature version 2 for request.
func signatureV2(cred *Credential, method string, encodedResource string, encodedQuery string, headers http.Header) string {
	stringToSign := getStringToSignV2(method, encodedResource, encodedQuery, headers, "")
	signature := calculateSignatureV2(stringToSign, cred.SecretKey)
	return signV2Algorithm + " " + cred.AccessKey + ":" + signature
}

// getStringToSignV2 - string to sign in accordance with
//   - http://docs.aws.amazon.com/AmazonS3/latest/dev/auth-request-sig-v2.html
func getStringToSignV2(method string, encodedResource, encodedQuery string, headers http.Header, expires string) string {
	canonicalHeaders := canonicalizedAmzHeadersV2(headers)
	if len(canonicalHeaders) > 0 {
		canonicalHeaders += "\n"
	}

	// From the Amazon docs:
	//
	// StringToSign = HTTP-Verb + "\n" +
	// 	 Content-MD5 + "\n" +
	//	 Content-Type + "\n" +
	//	 Date + "\n" +
	//	 CanonicalizedAmzHeaders +
	//	 CanonicalizedResource;
	stringToSign := method + "\n"
	stringToSign += headers.Get("Content-Md5") + "\n"
	stringToSign += headers.Get("Content-Type") + "\n"

	if expires != "" {
		stringToSign += expires + "\n"
	} else if headers.Get("x-amz-date") != "" {
		// Signed among the x-amz-* headers. Date is not signed then.
		stringToSign += "\n"
	} else {
		stringToSign += headers.Get("Date") + "\n"
	}
	stringToSign += canonicalHeaders
	stringToSign += canonicalizedResourceV2(encodedResource, encodedQuery)
	return stringToSign
}

// responseOverridePrefix starts the query keys that set a header of the response.
// Signature V2 signs their values without the escapes of the URL.
const responseOverridePrefix = "response-"

// canonicalizedResourceV2 - canonicalize the resource string for signature V2.
func canonicalizedResourceV2(encodedResource, encodedQuery string) string {
	queries := strings.Split(encodedQuery, "&")
	keyval := make(map[string][]string)
	for _, query := range queries {
		key, val, _ := strings.Cut(query, "=")
		if strings.HasPrefix(key, responseOverridePrefix) {
			if unescaped, err := url.QueryUnescape(val); err == nil {
				val = unescaped
			}
		}
		keyval[key] = append(keyval[key], val)
	}

	// Every value of a repeated key is signed: handlers read the first one.
	var canonicalQueries []string
	for _, resource := range resourceList {
		for _, val := range keyval[resource] {
			if val == "" {
				canonicalQueries = append(canonicalQueries, resource)
				continue
			}
			canonicalQueries = append(canonicalQueries, resource+"="+val)
		}
	}

	// The queries will be already sorted as resourceList is sorted.
	if len(canonicalQueries) == 0 {
		return encodedResource
	}

	// If queries are present then the canonicalized resource is set to encodedResource + "?" + strings.Join(canonicalQueries, "&")
	return encodedResource + "?" + strings.Join(canonicalQueries, "&")
}

// canonicalizedAmzHeadersV2 - canonicalize the x-amz-* headers for signature V2.
func canonicalizedAmzHeadersV2(headers http.Header) string {
	var keys []string
	keyval := make(map[string]string)
	for key := range headers {
		lkey := strings.ToLower(key)
		if !strings.HasPrefix(lkey, "x-amz-") {
			continue
		}
		keys = append(keys, lkey)
		keyval[lkey] = strings.Join(headers[key], ",")
	}
	sort.Strings(keys)

	var canonicalHeaders []string
	for _, key := range keys {
		canonicalHeaders = append(canonicalHeaders, key+":"+keyval[key])
	}
	return strings.Join(canonicalHeaders, "\n")
}

// calculateSignatureV2 - calculates signature version 2.
func calculateSignatureV2(stringToSign string, secret string) string {
	hm := hmac.New(sha1.New, []byte(secret))
	hm.Write([]byte(stringToSign))
	return base64.StdEncoding.EncodeToString(hm.Sum(nil))
}

// compareSignatureV2 returns true if and only if both signatures
// are equal. The signatures are expected to be base64 encoded strings
// according to the AWS S3 signature V2 spec.
func compareSignatureV2(sig1, sig2 string) bool {
	// Decode signature string to binary byte-sequence representation is required
	// as Base64 encoding of a value is not unique:
	// For example "aGVsbG8=" and "aGVsbG8=\r" will result in the same byte slice.
	signature1, err := base64.StdEncoding.DecodeString(sig1)
	if err != nil {
		return false
	}
	signature2, err := base64.StdEncoding.DecodeString(sig2)
	if err != nil {
		return false
	}
	return subtle.ConstantTimeCompare(signature1, signature2) == 1
}

// Return signature-v2 for the presigned request.
func preSignatureV2(cred *Credential, method string, encodedResource string, encodedQuery string, headers http.Header, expires string) string {
	stringToSign := getStringToSignV2(method, encodedResource, encodedQuery, headers, expires)
	return calculateSignatureV2(stringToSign, cred.SecretKey)
}
