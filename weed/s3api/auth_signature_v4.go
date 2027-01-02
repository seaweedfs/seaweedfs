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
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"maps"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/gorilla/mux"
	"golang.org/x/net/http/httpguts"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	weed_iam "github.com/seaweedfs/seaweedfs/weed/iam"
	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/iam/utils"

	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

func (iam *IdentityAccessManagement) reqSignatureV4Verify(r *http.Request) (*Identity, s3err.ErrorCode) {
	if !isRequestSignatureV4(r) && !isRequestPresignedSignatureV4(r) {
		return nil, s3err.ErrAccessDenied
	}
	identity, _, _, authInfo, errCode := iam.verifyV4Signature(r, false)
	if errCode != s3err.ErrNone {
		return identity, errCode
	}
	hashedPayload := authInfo.HashedPayload
	if hashedPayload == unsignedPayload && authInfo.signsHeader("X-Amz-Content-Sha256") {
		// A presigned URL can have the hash in a header only.
		hashedPayload = payloadHashHeader(r)
	}
	if signedHash, _ := decodeContentSha256(hashedPayload); signedHash == nil {
		s3_constants.RecordUnsignedBody(r.Context())
	}
	return identity, bindSignedPayload(r, hashedPayload)
}

// Constants specific to this file
const (
	emptySHA256                   = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	streamingContentSHA256        = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"
	streamingContentSHA256Trailer = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER"
	streamingUnsignedPayload      = "STREAMING-UNSIGNED-PAYLOAD-TRAILER"
	unsignedPayload               = "UNSIGNED-PAYLOAD"
	// Limit for IAM/STS request body size to prevent DoS attacks
	iamRequestBodyLimit = 10 * (1 << 20) // 10 MiB
)

// streamHashRequestBody computes SHA256 hash incrementally while preserving the body.
func streamHashRequestBody(r *http.Request, sizeLimit int64) (string, error) {
	if r.Body == nil {
		return emptySHA256, nil
	}

	body, err := readRequestBody(r, sizeLimit)
	if err != nil {
		return "", err
	}

	(&signedPayloadBody{data: bytes.NewReader(body)}).wrap(&r.Body)

	if len(body) == 0 {
		return emptySHA256, nil
	}

	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:]), nil
}

// getContentSha256Cksum retrieves the "x-amz-content-sha256" header value.
func getContentSha256Cksum(r *http.Request) string {
	// If the client sends a SHA256 checksum of the object in this header, use it.
	if v := r.Header.Get("X-Amz-Content-Sha256"); v != "" {
		return v
	}

	// For a presigned request we look at the query param for sha256.
	if isRequestPresignedSignatureV4(r) {
		// X-Amz-Content-Sha256 header value is optional for presigned requests.
		return unsignedPayload
	}

	// X-Amz-Content-Sha256 header value is required for all non-presigned requests.
	return emptySHA256
}

// normalizePayloadHash converts base64-encoded payload hash to hex format.
// AWS SigV4 canonical requests always use hex-encoded SHA256.
func normalizePayloadHash(payloadHashValue string) string {
	// Special values and hex-encoded hashes don't need conversion
	if payloadHashValue == emptySHA256 || payloadHashValue == unsignedPayload ||
		payloadHashValue == streamingContentSHA256 || payloadHashValue == streamingContentSHA256Trailer ||
		payloadHashValue == streamingUnsignedPayload || len(payloadHashValue) == 64 {
		return payloadHashValue
	}

	// Try to decode as base64 and convert to hex
	if decodedBytes, err := base64.StdEncoding.DecodeString(payloadHashValue); err == nil && len(decodedBytes) == 32 {
		return hex.EncodeToString(decodedBytes)
	}

	return payloadHashValue
}

// RequestSigningScope extracts the region and service from the SigV4
// credential scope (…/region/service/aws4_request). The service selects the API,
// so the scope has to come from the credential that authentication verifies.
func RequestSigningScope(r *http.Request) (region, service string) {
	var credential string
	switch {
	case isRequestSignatureV2(r) || isRequestPresignedSignatureV2(r):
		// Signature V2 has no scope.
	case isRequestPresignedSignatureV4(r):
		credential = r.URL.Query().Get("X-Amz-Credential")
	case isRequestSignatureV4(r):
		v4Auth := strings.Replace(r.Header.Get("Authorization"), " ", "", -1)
		v4Auth = strings.TrimPrefix(v4Auth, signV4Algorithm)
		for _, field := range strings.Split(v4Auth, ",") {
			if cred, ok := strings.CutPrefix(strings.TrimSpace(field), "Credential="); ok {
				credential = cred
				break
			}
		}
	}
	if parts := strings.Split(credential, "/"); len(parts) == 5 {
		return parts[2], parts[3]
	}
	return "", ""
}

// signValues data type represents structured form of AWS Signature V4 header.
type signValues struct {
	Credential    credentialHeader
	SignedHeaders []string
	Signature     string
}

// parseSignV4 parses the authorization header for signature v4.
func parseSignV4(v4Auth string) (sv signValues, aec s3err.ErrorCode) {
	// Replace all spaced strings, some clients can send spaced
	// parameters and some won't. So we pro-actively remove any spaces
	// to make parsing easier.
	v4Auth = strings.Replace(v4Auth, " ", "", -1)
	if v4Auth == "" {
		return sv, s3err.ErrAuthHeaderEmpty
	}

	// Verify if the header algorithm is supported or not.
	if !strings.HasPrefix(v4Auth, signV4Algorithm) {
		return sv, s3err.ErrSignatureVersionNotSupported
	}

	// Strip off the Algorithm prefix.
	v4Auth = strings.TrimPrefix(v4Auth, signV4Algorithm)
	authFields := strings.Split(strings.TrimSpace(v4Auth), ",")
	malformed := len(authFields) != 3
	var hasCredential, hasSignature bool
	for _, field := range authFields {
		field = strings.TrimSpace(field)
		malformed = malformed || field == ""
		hasCredential = hasCredential || strings.HasPrefix(field, "Credential=")
		hasSignature = hasSignature || strings.HasPrefix(field, "Signature=")
	}
	if malformed {
		// AWS distinguishes which required field is absent.
		if !hasCredential {
			return sv, s3err.ErrInvalidArgument
		}
		return sv, s3err.ErrAuthorizationHeaderMalformed
	}

	// Initialize signature version '4' structured header.
	signV4Values := signValues{}

	var err s3err.ErrorCode
	// Save credential values.
	signV4Values.Credential, err = parseCredentialHeader(authFields[0])
	if err == s3err.ErrMalformedCredentialDate {
		err = s3err.ErrAuthorizationHeaderMalformedCredentialDate
	}
	if err != s3err.ErrNone {
		return sv, err
	}

	// Save signed headers.
	signV4Values.SignedHeaders, err = parseSignedHeader(authFields[1])
	if err != s3err.ErrNone {
		return sv, err
	}

	// Save signature.
	signV4Values.Signature, err = parseSignature(authFields[2])
	if err != s3err.ErrNone {
		return sv, err
	}

	// Return the structure here.
	return signV4Values, s3err.ErrNone
}

// buildPathWithForwardedPrefix combines forwarded prefix with URL path while preserving S3 key semantics.
// This function avoids path.Clean which would collapse "//" and dot segments, breaking S3 signatures.
// It only normalizes the join boundary to avoid double slashes between prefix and path.
func buildPathWithForwardedPrefix(forwardedPrefix, urlPath string) string {
	if forwardedPrefix == "" {
		return urlPath
	}
	// Ensure single leading slash on prefix
	if !strings.HasPrefix(forwardedPrefix, "/") {
		forwardedPrefix = "/" + forwardedPrefix
	}
	// Join without collapsing interior segments; only fix a double slash at the boundary
	var joined string
	if strings.HasSuffix(forwardedPrefix, "/") && strings.HasPrefix(urlPath, "/") {
		joined = forwardedPrefix + urlPath[1:]
	} else if urlPath == "" {
		joined = forwardedPrefix
	} else if !strings.HasSuffix(forwardedPrefix, "/") && !strings.HasPrefix(urlPath, "/") {
		joined = forwardedPrefix + "/" + urlPath
	} else {
		joined = forwardedPrefix + urlPath
	}
	// Trailing slash semantics inherited from urlPath (already present if needed)
	return joined
}

// v4AuthInfo holds the parsed authentication data from a request,
// whether it's from the Authorization header or presigned URL query parameters.
type v4AuthInfo struct {
	Signature     string
	AccessKey     string
	SignedHeaders []string
	Date          time.Time
	Region        string
	Service       string
	Scope         string
	HashedPayload string
	IsPresigned   bool
}

// signsHeader reports whether SignedHeaders has the header of that canonical name.
func (a *v4AuthInfo) signsHeader(canonicalName string) bool {
	return slices.ContainsFunc(a.SignedHeaders, func(name string) bool {
		return http.CanonicalHeaderKey(name) == canonicalName
	})
}

// verifyV4Signature is the single entry point for verifying any AWS Signature V4 request.
// It handles standard requests, presigned URLs, and the seed signature for streaming uploads.
func (iam *IdentityAccessManagement) verifyV4Signature(r *http.Request, shouldCheckPermissions bool) (identity *Identity, credential *Credential, calculatedSignature string, authInfo *v4AuthInfo, errCode s3err.ErrorCode) {
	// 1. Extract authentication information from header or query parameters
	authInfo, errCode = extractV4AuthInfo(r)
	if errCode != s3err.ErrNone {
		return nil, nil, "", nil, errCode
	}
	if bucket, _ := s3_constants.GetBucketAndObject(r); bucket != "" {
		if errCode = checkSigningService(authInfo.Service, authInfo.IsPresigned); errCode != s3err.ErrNone {
			return nil, nil, "", nil, errCode
		}
	}
	if errCode = iam.checkSigningRegion(authInfo.Region, authInfo.Service, authInfo.IsPresigned); errCode != s3err.ErrNone {
		return nil, nil, "", nil, errCode
	}

	var cred *Credential

	// 2. Resolve the credential. An access key id is the session's when its token says
	// so, also if a configured key has the same id. Any other token is ignored for a
	// configured key: credential vendors like Unity Catalog emit one with static
	// credentials too, and it adds nothing the signature does not prove.
	sessionToken := extractSessionToken(r)
	var found bool
	identity, cred, found, errCode = iam.lookupSessionOrStoredKey(r, sessionToken, authInfo.AccessKey)
	if errCode != s3err.ErrNone {
		return nil, nil, "", nil, errCode
	}
	switch {
	case found:
		// Check service account expiration
		if cred.isCredentialExpired() {
			glog.V(2).Infof("Service account credential %s has expired (expiration: %d, now: %d)",
				authInfo.AccessKey, cred.Expiration, time.Now().Unix())
			return nil, nil, "", nil, s3err.ErrAccessDenied
		}
		if sessionToken != "" {
			*r = *r.WithContext(s3_constants.IgnoreSessionTokenInContext(r.Context()))
		}
	case sessionToken != "":
		// The session's.
	default:
		// Log detailed error information for InvalidAccessKeyId (avoid slice allocation for performance)
		iam.m.RLock()
		keyCount := len(iam.accessKeyIdent)
		iam.m.RUnlock()

		glog.Warningf("InvalidAccessKeyId: attempted key '%s' not found. Available keys: %d, Auth enabled: %v",
			authInfo.AccessKey, keyCount, iam.isAuthEnabled)
		return nil, nil, "", nil, s3err.ErrInvalidAccessKeyID
	}

	// 3. Perform permission check
	if shouldCheckPermissions {
		bucket, object := s3_constants.GetBucketAndObject(r)
		action := s3_constants.ACTION_READ
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			action = s3_constants.ACTION_WRITE
		}

		// Use centralized permission check
		if errCode = iam.VerifyActionPermission(r, identity, Action(action), bucket, object); errCode != s3err.ErrNone {
			return nil, nil, "", nil, errCode
		}
	}

	// 4. Handle presigned request expiration
	if authInfo.IsPresigned {
		if errCode = checkPresignedRequestExpiry(r, authInfo.Date); errCode != s3err.ErrNone {
			return nil, nil, "", nil, errCode
		}
	}

	// 5. Extract headers that were part of the signature
	hosts := iam.hostNamesOf(r)
	extractedSignedHeaders, errCode := extractSignedHeaders(authInfo.SignedHeaders, r, hosts.external)
	if errCode != s3err.ErrNone {
		return nil, nil, "", nil, errCode
	}

	// 5a. Reject requests with headers that require signing outside of SignedHeaders.
	// Without this check a presigned-URL holder can inject unsigned headers
	// (x-amz-tagging, x-amz-acl, x-amz-meta-*, x-amz-storage-class, x-amz-object-lock-*,
	// x-amz-server-side-encryption*, etc.) that downstream handlers still persist.
	if errCode = verifySignedHeadersCoverage(r, authInfo.SignedHeaders, authInfo.IsPresigned); errCode != s3err.ErrNone {
		return nil, nil, "", nil, errCode
	}

	// 5b. Clients send this one to every catalog, so it is ignored unless signed, not refused.
	if _, sent := r.Header[s3_constants.IcebergAccessDelegation]; sent && !authInfo.signsHeader(s3_constants.IcebergAccessDelegation) {
		glog.V(2).Infof("%s %s: ignore %s, which is not in SignedHeaders", r.Method, r.URL.Path, s3_constants.IcebergAccessDelegation)
		r.Header.Del(s3_constants.IcebergAccessDelegation)
	}

	// 6. Get the query string for the canonical request
	queryStr := getCanonicalQueryString(r, authInfo.IsPresigned)

	if errCode = refuseFips140ShortSecret(r.Context(), s3err.RemoteIP(r), identity, cred); errCode != s3err.ErrNone {
		return nil, nil, "", nil, errCode
	}

	// The body comes after all that the headers alone can refuse, such as an
	// unknown access key.
	if errCode = hashUndeclaredPayload(r, authInfo); errCode != s3err.ErrNone {
		return nil, nil, "", nil, errCode
	}

	// 7. Define a closure for the core verification logic to avoid repetition
	verify := func(urlPath string) (string, s3err.ErrorCode) {
		return calculateAndVerifySignature(
			cred.SecretKey,
			r.Method,
			urlPath,
			queryStr,
			extractedSignedHeaders,
			authInfo,
		)
	}

	// 8. Verify the signature for each plausible host value: when X-Forwarded-Host carries
	// no port, the client may have signed the Host header the proxy kept or the forwarded
	// host and port, and the headers alone cannot tell which.
	// A router that rewrote the request path (e.g. the Iceberg catalog's
	// doubled-/v1 collapse) records the client-sent path in the context;
	// the signature covers that original path.
	pathForSignature := s3_constants.GetOriginalRequestPathFromContext(r)
	if pathForSignature == "" {
		pathForSignature = r.URL.EscapedPath()
		if pathForSignature == "" {
			pathForSignature = r.URL.Path
		}
	}
	// The signature is checked against prefix+path but the request is routed
	// and authorized on path alone, so only a trusted proxy may set the prefix.
	iam.m.RLock()
	trustedPeer := iam.trustedProxies.IsTrustedPeer(r)
	iam.m.RUnlock()
	forwardedPrefix := ""
	if trustedPeer {
		forwardedPrefix = r.Header.Get("X-Forwarded-Prefix")
	}
	// 9. Candidate paths: the decoded path that an S3 client encodes once when
	// signing, and the escaped path that clients of other services encode again;
	// each with the forwarded prefix first.
	signaturePaths := []string{pathForSignature}
	if decodedPath, decodeErr := url.PathUnescape(pathForSignature); decodeErr == nil && decodedPath != pathForSignature {
		signaturePaths = []string{decodedPath}
		if mayEncodePathTwice(r, authInfo, pathForSignature) {
			signaturePaths = append(signaturePaths, pathForSignature)
		}
	}
	if forwardedPrefix != "" {
		prefixedPaths := make([]string, 0, 2*len(signaturePaths))
		for _, p := range signaturePaths {
			prefixedPaths = append(prefixedPaths, buildPathWithForwardedPrefix(forwardedPrefix, p))
		}
		signaturePaths = append(prefixedPaths, signaturePaths...)
	}
	var matchedHost string
hostCandidates:
	for i, hostCandidate := range extractHostHeaderCandidates(r, hosts.external) {
		if i > 0 && !replaceSignedHostHeader(extractedSignedHeaders, hostCandidate) {
			break
		}
		for _, p := range signaturePaths {
			if calculatedSignature, errCode = verify(p); errCode == s3err.ErrNone {
				matchedHost = hostCandidate
				break hostCandidates
			}
		}
	}

	if matchedHost != "" {
		// The key of the credential that verified: the audit log and the
		// catalog's vended sessions name it (never a key re-read from the request).
		// Recorded before the retarget check so that refusal names it too.
		s3_constants.RecordAccessKeyId(r.Context(), cred.AccessKey)
		s3_constants.RecordCredentialExpiration(r.Context(), cred.Expiration)
		if found {
			s3_constants.RecordStoredAccessKeyId(r.Context(), cred.AccessKey, cred.SecretKey)
		}
		if !iam.signedHostAddressesRoute(r, matchedHost, authInfo) {
			glog.V(2).Infof("reject %s %s: signed host %q does not address the route of host %q",
				r.Method, r.URL.Path, matchedHost, r.Host)
			return nil, nil, "", nil, s3err.ErrAccessDenied
		}
		if authInfo.IsPresigned {
			if errCode = applyPresignedQueryHeaders(r); errCode != s3err.ErrNone {
				return nil, nil, "", nil, errCode
			}
		}
		return identity, cred, calculatedSignature, authInfo, s3err.ErrNone
	}

	return nil, nil, "", nil, errCode
}

// mayEncodePathTwice reports whether the signer may have encoded the escaped path
// again. On an object that would be the signature of another key, the one with
// literal percent signs: %2541 is how a client signs the key %41.
func mayEncodePathTwice(r *http.Request, authInfo *v4AuthInfo, escapedPath string) bool {
	if bucket, _ := s3_constants.GetBucketAndObject(r); bucket != "" {
		return false
	}
	if authInfo.Service != "s3" {
		return true
	}
	// Catalog clients sign for s3 too. They escape the separator of a namespace, for
	// one, but nothing that a route or a name is made of.
	if authInfo.IsPresigned || !strings.HasPrefix(escapedPath, "/v1/") {
		return false
	}
	for _, escaped := range strings.Split(escapedPath, "%")[1:] {
		c, err := strconv.ParseUint(escaped[:2], 16, 8)
		if err != nil || c != '.' && c != '~' && isPathUnreservedChar(rune(c)) {
			return false
		}
	}
	return true
}

func replaceSignedHostHeader(headers http.Header, host string) bool {
	replaced := false
	for name := range headers {
		if strings.EqualFold(name, "host") {
			headers[name] = []string{host}
			replaced = true
		}
	}
	return replaced
}

// lookupSessionOrStoredKey finds the credential of accessKey: the temporary one that
// sessionToken carries, or else the configured one, for which stored is true. Without
// either, the error is that of the token, or none if there is no token.
func (iam *IdentityAccessManagement) lookupSessionOrStoredKey(r *http.Request, sessionToken, accessKey string) (identity *Identity, cred *Credential, stored bool, errCode s3err.ErrorCode) {
	if sessionToken != "" {
		if identity, cred, errCode = iam.validateSTSSessionToken(r, sessionToken, accessKey); errCode == s3err.ErrNone {
			return identity, cred, false, s3err.ErrNone
		}
	}
	if identity, cred, stored = iam.lookupByAccessKey(accessKey); stored {
		errCode = s3err.ErrNone
	}
	return identity, cred, stored, errCode
}

// validateSTSSessionToken validates an STS session token and extracts temporary credentials
func (iam *IdentityAccessManagement) validateSTSSessionToken(r *http.Request, sessionToken string, accessKey string) (*Identity, *Credential, s3err.ErrorCode) {
	// Check if IAM integration is available
	if iam.iamIntegration == nil {
		glog.V(2).Infof("IAM integration not available, cannot validate session token")
		return nil, nil, s3err.ErrInvalidAccessKeyID
	}

	// Validate the session token with the STS service
	ctx := r.Context()
	sessionInfo, err := iam.iamIntegration.ValidateSessionToken(ctx, sessionToken)
	if err != nil {
		glog.V(2).Infof("Failed to validate STS session token: %v", err)
		return nil, nil, s3err.ErrInvalidAccessKeyID
	}

	// Check if sessionInfo is nil
	if sessionInfo == nil {
		glog.Warningf("STS service returned nil session info for token validation")
		return nil, nil, s3err.ErrInvalidAccessKeyID
	}

	// Check if Credentials are nil
	if sessionInfo.Credentials == nil {
		glog.Warningf("STS service returned nil credentials in session info")
		return nil, nil, s3err.ErrInvalidAccessKeyID
	}

	// Validate that credentials have the required access key
	if sessionInfo.Credentials.AccessKeyId == "" {
		glog.Warningf("STS service returned empty AccessKeyId in credentials")
		return nil, nil, s3err.ErrInvalidAccessKeyID
	}

	// Verify that the access key in the request matches the one in the session token
	if sessionInfo.Credentials.AccessKeyId != accessKey {
		// Mask access keys to avoid exposing credentials in logs
		truncateKey := func(k string) string {
			const mask = "***"
			if len(k) > 4 {
				return k[:4] + mask
			}
			return mask
		}
		glog.V(2).Infof("Access key mismatch: request has %s, session token has %s",
			truncateKey(accessKey), truncateKey(sessionInfo.Credentials.AccessKeyId))
		return nil, nil, s3err.ErrInvalidAccessKeyID
	}

	// Check if the session has expired
	if sessionInfo.ExpiresAt.IsZero() {
		glog.Warningf("STS service returned zero/empty expiration time")
		return nil, nil, s3err.ErrInvalidAccessKeyID
	}

	if time.Now().After(sessionInfo.ExpiresAt) {
		glog.V(2).Infof("STS session has expired at %v", sessionInfo.ExpiresAt)
		return nil, nil, s3err.ErrExpiredToken
	}

	// A session the table catalog vended for a static access key is bound to
	// that key, as a role session is bound to its role's ID: deleting or
	// deactivating the key, or deleting or disabling its identity, ends the
	// session at its next request instead of at its expiry. Sessions minted
	// before the binding existed carry only the audit field and stay unbound.
	// What a policy denies that identity is denied to the session, too.
	var vendedTo *Identity
	if sessionInfo.IdentityProvider == icebergVendedCredentialsProvider && sessionInfo.BoundAccessKeyId != "" {
		if errCode := iam.sessionKeyLive(sessionInfo.ExternalUserId, sessionInfo.BoundAccessKeyId, sessionInfo.BoundAccessKeyFingerprint); errCode != s3err.ErrNone {
			glog.V(2).Infof("vended STS session %s: identity %q or the access key it was vended for is gone, disabled or inactive",
				sessionInfo.SessionId, sessionInfo.ExternalUserId)
			return nil, nil, errCode
		}
		if vendedTo = iam.lookupByIdentityName(sessionInfo.ExternalUserId); vendedTo == nil {
			return nil, nil, s3err.ErrInvalidAccessKeyID
		}
	}

	// One that was vended for a client certificate or an anonymous request ends with
	// that identity in the same way.
	if sessionInfo.BoundIdentity != "" && !iam.unsignedIdentityLive(sessionInfo.BoundIdentity, sessionInfo.BoundCertificate) {
		glog.V(2).Infof("vended STS session %s: identity %q or its certificate entry is gone or disabled", sessionInfo.SessionId, sessionInfo.BoundIdentity)
		return nil, nil, s3err.ErrInvalidAccessKeyID
	}

	// It is bound to the table or view it was vended for as well, whose location
	// can go to another one after a drop.
	if sessionInfo.IdentityProvider == icebergVendedCredentialsProvider && sessionInfo.BoundResource != "" {
		errCode := s3err.ErrAccessDenied
		if iam.vendedRecordLive != nil {
			errCode = iam.vendedRecordLive(ctx, sessionInfo.BoundResource)
		}
		if errCode != s3err.ErrNone {
			glog.V(2).Infof("vended STS session %s: refused for the record %s", sessionInfo.SessionId, sessionInfo.BoundResource)
			// Spark's DROP TABLE ... PURGE looks for the metadata file after
			// the drop, and only a miss tells it that the files are gone.
			if _, object := s3_constants.GetBucketAndObject(r); errCode == s3err.ErrAccessDenied && object != "" &&
				(r.Method == http.MethodGet || r.Method == http.MethodHead) {
				errCode = s3err.ErrNoSuchKey
			}
			return nil, nil, errCode
		}
	}

	// A federation token, or a session a user assumed for itself, has the user
	// where others have a role. It has the rights the user has now, and ends
	// with the user or the key it was requested with.
	policyNames, userIsAdmin := sessionInfo.Policies, false
	var sessionUser *Identity
	owner := utils.ExtractUserNameFromPrincipal(sessionInfo.RoleArn)
	if owner != "" {
		user := iam.lookupByIdentityName(owner)
		if user == nil || user.Disabled {
			glog.V(2).Infof("STS session %s: user %q is gone or disabled", sessionInfo.SessionId, owner)
			return nil, nil, s3err.ErrInvalidAccessKeyID
		}
		// Sessions issued by earlier versions do not name their key.
		if sessionInfo.BoundAccessKeyId != "" {
			if errCode := iam.sessionKeyLive(owner, sessionInfo.BoundAccessKeyId, sessionInfo.BoundAccessKeyFingerprint); errCode != s3err.ErrNone {
				glog.V(2).Infof("STS session %s: the access key of user %q it was requested with is gone or inactive", sessionInfo.SessionId, owner)
				return nil, nil, errCode
			}
		}
		policyNames, userIsAdmin = iam.attachedPolicyNames(user), user.isAdmin()
		sessionUser = user
	}

	// Validate required credential fields
	if sessionInfo.Credentials.SecretAccessKey == "" {
		glog.Warningf("STS service returned empty SecretAccessKey in credentials")
		return nil, nil, s3err.ErrInvalidAccessKeyID
	}

	// Validate principal information
	if sessionInfo.AssumedRoleUser == "" || sessionInfo.Principal == "" {
		glog.Warningf("STS service returned empty AssumedRoleUser or Principal (user=%q, principal=%q)",
			sessionInfo.AssumedRoleUser, sessionInfo.Principal)
		return nil, nil, s3err.ErrInvalidAccessKeyID
	}

	// Create a credential from the session info
	cred := &Credential{
		AccessKey:  sessionInfo.Credentials.AccessKeyId,
		SecretKey:  sessionInfo.Credentials.SecretAccessKey,
		Status:     weed_iam.AccessKeyStatusActive,
		Expiration: sessionInfo.ExpiresAt.Unix(),
	}

	// Create claims map from request context
	// The request context contains user information from the original OIDC token
	// that was used in AssumeRoleWithWebIdentity (e.g., preferred_username, email, etc.)
	claims := make(map[string]interface{}, len(sessionInfo.RequestContext))
	for k, v := range sessionInfo.RequestContext {
		claims[k] = v
	}
	// Token attributes reach the request context; only the bearer path asserts trusted issuers.
	delete(claims, "seaweed:oidc-issuers")
	delete(claims, s3_constants.SessionOwnersClaim)
	if owner != "" {
		delete(claims, "is_admin")
		// A federation token has the policies of an admin only.
		if userIsAdmin && utils.ExtractRoleNameFromPrincipal(sessionInfo.Principal) != "" {
			claims["is_admin"] = true
		}
	}
	if s3iam, ok := iam.iamIntegration.(*S3IAMIntegration); ok && s3iam.iamManager != nil {
		names, owners, err := s3iam.iamManager.SessionPolicies(ctx, sessionInfo)
		if errors.Is(err, integration.ErrSessionRoleGone) {
			glog.V(2).Infof("STS session %s: %v", sessionInfo.SessionId, err)
			return nil, nil, s3err.ErrAccessDenied
		}
		if err != nil {
			glog.Errorf("STS session %s: %v", sessionInfo.SessionId, err)
			return nil, nil, s3err.ErrInternalError
		}
		if owner == "" {
			policyNames = names
		}
		claims[s3_constants.SessionOwnersClaim] = owners
	}
	// The session's user is the one it was issued to, never a claim the
	// identity provider forwarded. A name from a provider is not that of the
	// local user who has it too.
	if sessionInfo.ProviderIssuer != "" {
		claims["iss"] = sessionInfo.ProviderIssuer
	}
	if sessionInfo.FromLDAP {
		claims[policy_engine.LDAPUsernameKey] = sessionInfo.ExternalUserId
	} else {
		delete(claims, policy_engine.LDAPUsernameKey) // a session from before it was left out
	}
	if sessionInfo.ExternalUserId != "" && !sessionInfo.HasNameOfLocalUser {
		claims["aws:username"] = sessionInfo.ExternalUserId
	} else {
		delete(claims, "aws:username")
	}
	if sessionInfo.ParentUser != "" {
		claims["aws:userid"] = sessionInfo.ParentUser
	} else {
		delete(claims, "aws:userid")
	}
	// A federation token, or a session a user assumed for itself, has the user
	// where others have a role. It has the tags the user has now.
	// The ARN of a user without a name ends in :user/.
	if userName := utils.ExtractUserNameFromPrincipal(sessionInfo.RoleArn); userName != "" || strings.HasSuffix(sessionInfo.RoleArn, ":user/") {
		if user := iam.lookupByIdentityName(userName); user != nil {
			maps.Copy(claims, principalTags(user.Claims))
		}
	}

	// Key the principal on the OIDC subject so a session resolves to the same
	// identity on the SigV4 and JWT paths (see s3_iam_middleware.go); fall back to
	// the assumed-role user when absent. Distinct per principal, not shared admin.
	principal := sessionInfo.Subject
	if principal == "" {
		principal = sessionInfo.AssumedRoleUser
	}
	identity := &Identity{
		Name:         principal,
		Account:      &Account{Id: principal, DisplayName: sessionInfo.SessionName, EmailAddress: principal + "@seaweedfs.local"},
		Credentials:  []*Credential{cred},
		PrincipalArn: sessionInfo.Principal,
		PolicyNames:  policyNames, // Populate PolicyNames for IAM authorization
		Claims:       claims,      // Populate Claims for policy variable substitution
		sessionUser:  sessionUser,
		sessionKey:   sessionInfo.BoundAccessKeyId,
		vendedTo:     vendedTo,
	}
	// ParentUser is set only for OIDC-federated sessions (see
	// AssumeRoleWithWebIdentity), so it gates the audit identity claim: without
	// it the request context's sub is the opaque session subject injected by
	// ValidateJWTWithClaims, not the OIDC subject, and must not be surfaced as
	// an authoritative identity.
	if sessionInfo.ParentUser != "" {
		identity.IdentityClaim = sts.ResolveIdentityClaim(sessionInfo.RequestContext)
	}

	glog.V(2).Infof("Successfully validated STS session token for principal: %s, assumed role user: %s",
		sessionInfo.Principal, sessionInfo.AssumedRoleUser)
	return identity, cred, s3err.ErrNone
}

// sessionKeyLive answers ErrNone while owner is a known, enabled
// identity holding accessKey as an active, unexpired credential, and
// ErrInvalidAccessKeyID (as for an unknown key) otherwise. A fingerprint set
// at mint time must still match, so a key re-created under the same id does
// not revive sessions the deleted original had carried. One map lookup under
// the read lock.
func (iam *IdentityAccessManagement) sessionKeyLive(owner, accessKey, fingerprint string) s3err.ErrorCode {
	if owner == "" || accessKey == "" {
		return s3err.ErrInvalidAccessKeyID
	}
	signingKey, previousKey := iam.stsSigningKeys()
	iam.m.RLock()
	defer iam.m.RUnlock()
	identity, ok := iam.nameToIdentity[owner]
	if !ok || identity == nil || identity.Disabled {
		return s3err.ErrInvalidAccessKeyID
	}
	for _, credential := range identity.Credentials {
		if credential == nil || credential.AccessKey != accessKey {
			continue
		}
		if credential.Status == iamAccessKeyStatusInactive || credential.isCredentialExpired() {
			return s3err.ErrInvalidAccessKeyID
		}
		matches := func(key []byte) bool {
			return s3_constants.StoredCredentialFingerprint(key, accessKey, credential.SecretKey) == fingerprint
		}
		if fingerprint != "" && !matches(signingKey) && !(len(previousKey) > 0 && matches(previousKey)) {
			return s3err.ErrInvalidAccessKeyID
		}
		return s3err.ErrNone
	}
	return s3err.ErrInvalidAccessKeyID
}

// calculateAndVerifySignature contains the core logic for creating the canonical request,
// string-to-sign, and comparing the final signature.
func calculateAndVerifySignature(secretKey, method, urlPath, queryStr string, extractedSignedHeaders http.Header, authInfo *v4AuthInfo) (string, s3err.ErrorCode) {
	signingKey := getSigningKey(secretKey, authInfo.Date.Format(yyyymmdd), authInfo.Region, authInfo.Service)
	var canonicalRequest, stringToSign, newSignature string
	for i, trim := range signV4HeaderValueTrims {
		cr := getCanonicalRequest(extractedSignedHeaders, authInfo.HashedPayload, queryStr, urlPath, method, trim)
		if i > 0 && cr == canonicalRequest {
			continue // same canonical request, same signature
		}
		canonicalRequest = cr
		stringToSign = getStringToSign(canonicalRequest, authInfo.Date, authInfo.Scope)
		newSignature = getSignature(signingKey, stringToSign)
		if compareSignatureV4(newSignature, authInfo.Signature) {
			keepSignedValues(extractedSignedHeaders, trim)
			return newSignature, s3err.ErrNone
		}
	}

	glog.V(4).Infof("Signature mismatch. Details:\n- CanonicalRequest: %q\n- StringToSign: %q\n- Calculated: %s, Provided: %s",
		canonicalRequest, stringToSign, newSignature, authInfo.Signature)
	return "", s3err.ErrSignatureDoesNotMatch
}

func extractV4AuthInfo(r *http.Request) (*v4AuthInfo, s3err.ErrorCode) {
	if isRequestPresignedSignatureV4(r) {
		return extractV4AuthInfoFromQuery(r)
	}
	return extractV4AuthInfoFromHeader(r)
}

const maxClockSkew = 15 * time.Minute

// checkClockSkew refuses a request signed more than 15 minutes away from the
// server's time, so that a captured one cannot be replayed later.
func checkClockSkew(signedAt time.Time) s3err.ErrorCode {
	if skew := time.Since(signedAt); skew > maxClockSkew || skew < -maxClockSkew {
		return s3err.ErrRequestTimeTooSkewed
	}
	return s3err.ErrNone
}

func extractV4AuthInfoFromHeader(r *http.Request) (*v4AuthInfo, s3err.ErrorCode) {
	authHeader := r.Header.Get("Authorization")
	signV4Values, errCode := parseSignV4(authHeader)
	if errCode != s3err.ErrNone {
		return nil, errCode
	}

	var t time.Time
	if xamz := r.Header.Get("x-amz-date"); xamz != "" {
		parsed, err := time.Parse(iso8601Format, xamz)
		if err != nil {
			return nil, s3err.ErrMalformedDate
		}
		t = parsed
	} else {
		ds := r.Header.Get("Date")
		if ds == "" {
			return nil, s3err.ErrMissingDateHeader
		}
		parsed, err := http.ParseTime(ds)
		if err != nil {
			return nil, s3err.ErrMalformedDate
		}
		t = parsed.UTC()
	}

	if errCode := checkClockSkew(t); errCode != s3err.ErrNone {
		return nil, errCode
	}

	// Normalize payload hash to hex format for canonical request
	// AWS SigV4 canonical requests always use hex-encoded SHA256
	normalizedPayload := normalizePayloadHash(getContentSha256Cksum(r))

	return &v4AuthInfo{
		Signature:     signV4Values.Signature,
		AccessKey:     signV4Values.Credential.accessKey,
		SignedHeaders: signV4Values.SignedHeaders,
		Date:          t,
		Region:        signV4Values.Credential.scope.region,
		Service:       signV4Values.Credential.scope.service,
		Scope:         signV4Values.Credential.getScope(),
		HashedPayload: normalizedPayload,
		IsPresigned:   false,
	}, s3err.ErrNone
}

// hashUndeclaredPayload puts the hash of the body into authInfo for a request
// to a service other than s3 that is signed in its header and declares none.
func hashUndeclaredPayload(r *http.Request, authInfo *v4AuthInfo) s3err.ErrorCode {
	if authInfo.IsPresigned || authInfo.Service == "s3" || authInfo.HashedPayload != emptySHA256 || r.Body == nil {
		return s3err.ErrNone
	}
	hashedPayload, err := streamHashRequestBody(r, s3_constants.GetRequestBodyLimitFromContext(r, iamRequestBodyLimit))
	if errors.Is(err, errRequestBodyTooLarge) {
		return s3err.ErrEntityTooLarge
	}
	if err != nil {
		return s3err.ErrInternalError
	}
	authInfo.HashedPayload = hashedPayload
	return s3err.ErrNone
}

func extractV4AuthInfoFromQuery(r *http.Request) (*v4AuthInfo, s3err.ErrorCode) {
	query := r.URL.Query()

	// Validate all required query parameters upfront for fail-fast behavior
	if query.Get("X-Amz-Algorithm") != signV4Algorithm {
		return nil, s3err.ErrSignatureVersionNotSupported
	}
	if query.Get("X-Amz-Date") == "" {
		return nil, s3err.ErrMissingDateHeader
	}
	if query.Get("X-Amz-Credential") == "" {
		return nil, s3err.ErrMissingFields
	}
	if query.Get("X-Amz-Signature") == "" {
		return nil, s3err.ErrMissingFields
	}
	if query.Get("X-Amz-SignedHeaders") == "" {
		return nil, s3err.ErrMissingFields
	}
	if query.Get("X-Amz-Expires") == "" {
		return nil, s3err.ErrInvalidQueryParams
	}
	signedHeaders, errCode := parseSignedHeaderList(query.Get("X-Amz-SignedHeaders"))
	if errCode != s3err.ErrNone {
		return nil, errCode
	}

	// Parse date
	dateStr := query.Get("X-Amz-Date")
	t, err := time.Parse(iso8601Format, dateStr)
	// Parse also takes a fraction of a second, of any length.
	if err != nil || len(dateStr) != len(iso8601Format) {
		return nil, s3err.ErrMalformedDate
	}

	// Parse credential header
	credHeader, errCode := parseCredentialHeader("Credential=" + query.Get("X-Amz-Credential"))
	if errCode != s3err.ErrNone {
		return nil, errCode
	}

	// For presigned URLs, X-Amz-Content-Sha256 must come from the query parameter
	// (or default to UNSIGNED-PAYLOAD) because that's what was used for signing.
	// We must NOT check the request header as it wasn't part of the signature calculation.
	hashedPayload := query.Get("X-Amz-Content-Sha256")
	if hashedPayload == "" {
		hashedPayload = unsignedPayload
	}

	return &v4AuthInfo{
		Signature:     query.Get("X-Amz-Signature"),
		AccessKey:     credHeader.accessKey,
		SignedHeaders: signedHeaders,
		Date:          t,
		Region:        credHeader.scope.region,
		Service:       credHeader.scope.service,
		Scope:         credHeader.getScope(),
		HashedPayload: hashedPayload,
		IsPresigned:   true,
	}, s3err.ErrNone
}

func getCanonicalQueryString(r *http.Request, isPresigned bool) string {
	queryForCanonical := r.URL.Query()
	if isPresigned {
		queryForCanonical.Del("X-Amz-Signature")
	}
	for key := range queryForCanonical {
		sort.Strings(queryForCanonical[key])
	}
	return queryForCanonical.Encode()
}

func checkPresignedRequestExpiry(r *http.Request, t time.Time) s3err.ErrorCode {
	expiresStr := r.URL.Query().Get("X-Amz-Expires")
	// X-Amz-Expires is validated as required in extractV4AuthInfoFromQuery,
	// so it should never be empty here
	expires, err := strconv.ParseInt(expiresStr, 10, 64)
	if err != nil {
		return s3err.ErrMalformedDate
	}

	// The maximum value for X-Amz-Expires is 604800 seconds (7 days)
	// Allow 0 but it will immediately fail expiration check
	if expires < 0 {
		return s3err.ErrNegativeExpires
	}
	if expires > 604800 {
		return s3err.ErrMaximumExpires
	}
	// Dated ahead, a URL would be good for longer than that: from now on until
	// seven days after its date.
	if time.Until(t) > maxClockSkew {
		return s3err.ErrRequestNotReadyYet
	}

	expirationTime := t.Add(time.Duration(expires) * time.Second)
	if time.Now().UTC().After(expirationTime) {
		return s3err.ErrExpiredPresignRequest
	}
	return s3err.ErrNone
}

func (iam *IdentityAccessManagement) doesSignatureMatch(r *http.Request) (*Identity, string, s3err.ErrorCode) {
	identity, _, calculatedSignature, _, errCode := iam.verifyV4Signature(r, false)
	return identity, calculatedSignature, errCode
}

func (iam *IdentityAccessManagement) doesPresignedSignatureMatch(r *http.Request) (*Identity, string, s3err.ErrorCode) {
	identity, _, calculatedSignature, _, errCode := iam.verifyV4Signature(r, false)
	return identity, calculatedSignature, errCode
}

// checkSigningService refuses a signature for another service on a bucket or an
// object, as AWS does. The routes of IAM, STS, tables and vectors have no bucket.
func checkSigningService(service string, credentialParam bool) s3err.ErrorCode {
	if service == "s3" {
		return s3err.ErrNone
	}
	if credentialParam {
		return s3err.ErrAuthorizationQueryWrongService
	}
	return s3err.ErrAuthorizationHeaderWrongService
}

// checkSigningRegion refuses an s3 signature scoped to a region other than the
// configured one, as AWS does, so a client missing its region setting fails
// here instead of only against AWS. IAM and STS signatures are left alone:
// SDKs scope those to us-east-1 whatever the client's region.
// credentialParam is true when the scope came from an X-Amz-Credential query
// or form field rather than the Authorization header.
func (iam *IdentityAccessManagement) checkSigningRegion(region, service string, credentialParam bool) s3err.ErrorCode {
	if iam.region == "" || service != "s3" || region == iam.region {
		return s3err.ErrNone
	}
	if credentialParam {
		return s3err.ErrAuthorizationQueryWrongRegion
	}
	return s3err.ErrAuthorizationHeaderWrongRegion
}

// checkUnverifiedSigningRegion checks the region of a signature that open mode
// does not verify, so a client signing for the wrong region still hears it.
func (iam *IdentityAccessManagement) checkUnverifiedSigningRegion(r *http.Request) s3err.ErrorCode {
	region, service := RequestSigningScope(r)
	if service == "" {
		return s3err.ErrNone
	}
	return iam.checkSigningRegion(region, service, isRequestPresignedSignatureV4(r))
}

// credentialHeader data type represents structured form of Credential
// string from authorization header.
type credentialHeader struct {
	accessKey string
	scope     struct {
		date    time.Time
		region  string
		service string
		request string
	}
}

func (c credentialHeader) getScope() string {
	return strings.Join([]string{
		c.scope.date.Format(yyyymmdd),
		c.scope.region,
		c.scope.service,
		c.scope.request,
	}, "/")
}

// maxCredentialScopeName is the longest region or service a credential may be scoped to. Each
// chunk of an upload in signed chunks is verified over the scope again.
const maxCredentialScopeName = 128

// parse credentialHeader string into its structured form.
func parseCredentialHeader(credElement string) (ch credentialHeader, aec s3err.ErrorCode) {
	creds := strings.SplitN(strings.TrimSpace(credElement), "=", 2)
	if len(creds) != 2 {
		return ch, s3err.ErrMissingFields
	}
	if creds[0] != "Credential" {
		return ch, s3err.ErrMissingCredTag
	}
	credElements := strings.Split(strings.TrimSpace(creds[1]), "/")
	if len(credElements) != 5 {
		return ch, s3err.ErrCredMalformed
	}
	// Save access key id.
	cred := credentialHeader{
		accessKey: credElements[0],
	}
	var e error
	cred.scope.date, e = time.Parse(yyyymmdd, credElements[1])
	if e != nil {
		return ch, s3err.ErrMalformedCredentialDate
	}

	cred.scope.region = credElements[2]
	cred.scope.service = credElements[3] // "s3"
	if len(cred.scope.region) > maxCredentialScopeName || len(cred.scope.service) > maxCredentialScopeName {
		return ch, s3err.ErrCredMalformed
	}
	cred.scope.request = credElements[4] // "aws4_request"
	return cred, s3err.ErrNone
}

// Parse signature from signature tag.
func parseSignature(signElement string) (string, s3err.ErrorCode) {
	signFields := strings.Split(strings.TrimSpace(signElement), "=")
	if len(signFields) != 2 {
		return "", s3err.ErrAuthorizationHeaderMalformed
	}
	if signFields[0] != "Signature" {
		return "", s3err.ErrMissingSignTag
	}
	if signFields[1] == "" {
		return "", s3err.ErrAuthorizationHeaderMalformed
	}
	signature := signFields[1]
	return signature, s3err.ErrNone
}

// Parse slice of signed headers from signed headers tag.
func parseSignedHeader(signedHdrElement string) ([]string, s3err.ErrorCode) {
	signedHdrFields := strings.Split(strings.TrimSpace(signedHdrElement), "=")
	if len(signedHdrFields) != 2 {
		return nil, s3err.ErrMissingFields
	}
	if signedHdrFields[0] != "SignedHeaders" {
		return nil, s3err.ErrMissingSignHeadersTag
	}
	return parseSignedHeaderList(signedHdrFields[1])
}

func parseSignedHeaderList(signedHeadersValue string) ([]string, s3err.ErrorCode) {
	if signedHeadersValue == "" {
		return nil, s3err.ErrMissingFields
	}
	signedHeaders := strings.Split(signedHeadersValue, ";")
	for _, header := range signedHeaders {
		if strings.TrimSpace(header) == "" {
			return nil, s3err.ErrMissingFields
		}
	}
	return signedHeaders, s3err.ErrNone
}

func (iam *IdentityAccessManagement) doesPolicySignatureV4Match(ctx context.Context, formValues http.Header) (*Identity, s3err.ErrorCode) {

	// Parse credential tag.
	credHeader, err := parseCredentialHeader("Credential=" + formValues.Get("X-Amz-Credential"))
	if err != s3err.ErrNone {
		return nil, err
	}
	if err = checkSigningService(credHeader.scope.service, true); err != s3err.ErrNone {
		return nil, err
	}
	if err = iam.checkSigningRegion(credHeader.scope.region, credHeader.scope.service, true); err != s3err.ErrNone {
		return nil, err
	}

	identity, cred, found := iam.lookupByAccessKey(credHeader.accessKey)
	if !found {
		// Log detailed error information for InvalidAccessKeyId (POST policy)
		iam.m.RLock()
		availableKeyCount := len(iam.accessKeyIdent)
		iam.m.RUnlock()

		glog.Warningf("InvalidAccessKeyId (POST policy): attempted key '%s' not found. Available keys: %d, Auth enabled: %v",
			credHeader.accessKey, availableKeyCount, iam.isAuthEnabled)

		return nil, s3err.ErrInvalidAccessKeyID
	}

	// Check service account expiration
	if cred.isCredentialExpired() {
		glog.V(2).Infof("Service account credential %s has expired (expiration: %d, now: %d)",
			credHeader.accessKey, cred.Expiration, time.Now().Unix())
		return nil, s3err.ErrAccessDenied
	}

	if errCode := refuseFips140ShortSecret(ctx, "", identity, cred); errCode != s3err.ErrNone {
		return nil, errCode
	}

	// Get signing key.
	signingKey := getSigningKey(cred.SecretKey, credHeader.scope.date.Format(yyyymmdd), credHeader.scope.region, credHeader.scope.service)

	// Get signature.
	newSignature := getSignature(signingKey, formValues.Get("Policy"))

	// Verify signature.
	if !compareSignatureV4(newSignature, formValues.Get("X-Amz-Signature")) {
		return nil, s3err.ErrSignatureDoesNotMatch
	}
	s3_constants.RecordAccessKeyId(ctx, cred.AccessKey)
	s3_constants.RecordStoredAccessKeyId(ctx, cred.AccessKey, cred.SecretKey)
	return identity, s3err.ErrNone
}

// sigV4PayloadHashHeader is x-amz-content-sha256. It participates in the
// canonical request via the payload-hash line regardless of whether it is
// listed in SignedHeaders, so tampering with it still breaks the signature.
// It is therefore exempted from the "all x-amz-* headers must be signed" rule
// for both header-based and presigned requests.
const sigV4PayloadHashHeader = "x-amz-content-sha256"

// presignedSigV4ProtocolHeaders lists SigV4 protocol parameters that are
// conveyed in the presigned URL's query string. Some clients and proxies echo
// them as request headers; those duplicates do not influence signature
// computation or object persistence and are exempted from the
// "all x-amz-* headers must be signed" rule for presigned requests only.
var presignedSigV4ProtocolHeaders = map[string]struct{}{
	"x-amz-algorithm":     {},
	"x-amz-credential":    {},
	"x-amz-date":          {},
	"x-amz-expires":       {},
	"x-amz-signedheaders": {},
	"x-amz-signature":     {},
}

// presignedUnsignedSSECHeaders exempts SSE-C key material that AWS requires to
// be sent but not signed on presigned requests: only the algorithm header is
// part of the signature calculation.
var presignedUnsignedSSECHeaders = map[string]struct{}{
	strings.ToLower(s3_constants.AmzServerSideEncryptionCustomerKey):              {},
	strings.ToLower(s3_constants.AmzServerSideEncryptionCustomerKeyMD5):           {},
	strings.ToLower(s3_constants.AmzCopySourceServerSideEncryptionCustomerKey):    {},
	strings.ToLower(s3_constants.AmzCopySourceServerSideEncryptionCustomerKeyMD5): {},
}

// presignedQueryHeaderNames are the headers, besides x-amz-meta-*, that a
// presigner may put in the signed query string instead. ACL and grant values
// are not listed: preparePutObjectACL reads them from the query itself.
var presignedQueryHeaderNames = map[string]bool{
	s3_constants.AmzObjectTagging:                        true,
	s3_constants.AmzStorageClass:                         true,
	"X-Amz-Website-Redirect-Location":                    true,
	s3_constants.AmzServerSideEncryption:                 true,
	s3_constants.AmzServerSideEncryptionAwsKmsKeyId:      true,
	s3_constants.AmzServerSideEncryptionContext:          true,
	s3_constants.AmzServerSideEncryptionBucketKeyEnabled: true,
	s3_constants.AmzObjectLockMode:                       true,
	s3_constants.AmzObjectLockRetainUntilDate:            true,
	s3_constants.AmzObjectLockLegalHold:                  true,
}

// presignedBucketQueryHeaderNames are those of CreateBucket.
var presignedBucketQueryHeaderNames = map[string]bool{
	s3_constants.AmzBucketObjectLockEnabled: true,
	s3_constants.AmzObjectOwnership:         true,
}

// presignedQueryHeaders returns the request headers carried by a presigned
// URL's query string.
func presignedQueryHeaders(r *http.Request) http.Header {
	_, object := s3_constants.GetBucketAndObject(r)
	headers := make(http.Header)
	for key, values := range parseRequestQuery(r) {
		name := http.CanonicalHeaderKey(key)
		taken := presignedBucketQueryHeaderNames[name]
		if object != "" {
			taken = presignedQueryHeaderNames[name] || hasPrefixFold(name, s3_constants.AmzUserMetaPrefix)
		}
		if taken {
			headers[name] = append(headers[name], values...)
		}
	}
	// The signature covers the values in sorted order only.
	for _, values := range headers {
		slices.Sort(values)
	}
	return headers
}

// takesPresignedQueryHeaders reports whether the request is a PutObject,
// CopyObject, CreateMultipartUpload or CreateBucket. A part upload or completion
// uses the settings of its upload, and subresource or STS requests store none.
func takesPresignedQueryHeaders(r *http.Request) bool {
	query := r.URL.Query()
	bucket, object := s3_constants.GetBucketAndObject(r)
	if object == "" {
		return bucket != "" && r.Method == http.MethodPut
	}
	if query.Has("uploadId") {
		return false
	}
	switch r.Method {
	case http.MethodPost:
		return query.Has("uploads")
	case http.MethodPut:
		for _, subresource := range []string{"tagging", "renameObject", "acl", "retention", "legal-hold"} {
			if query.Has(subresource) {
				return false
			}
		}
		return true
	}
	return false
}

// applyPresignedQueryHeaders adds a verified presigned upload's query headers
// to the request, so policies and handlers see them as if sent as headers. A
// header the client sent wins.
func applyPresignedQueryHeaders(r *http.Request) s3err.ErrorCode {
	if !takesPresignedQueryHeaders(r) {
		return s3err.ErrNone
	}
	headers := presignedQueryHeaders(r)
	for name := range headers {
		if _, sent := r.Header[name]; sent {
			delete(headers, name)
		} else if !httpguts.ValidHeaderFieldName(name) {
			return s3err.ErrInvalidRequest
		}
	}
	if settleHeaderLines(headers) != "" || !validHeaderValues(headers) {
		return s3err.ErrInvalidRequest
	}
	maps.Copy(r.Header, headers)
	return s3err.ErrNone
}

// onlyInQuery reports whether the query has a value for one of the headers that the
// request does not have as a header, nor got from a presigned query.
func onlyInQuery(r *http.Request, names ...string) bool {
	for key, values := range parseRequestQuery(r) {
		name := http.CanonicalHeaderKey(key)
		if slices.Contains(names, name) && r.Header.Get(name) == "" && strings.Join(values, "") != "" {
			return true
		}
	}
	return false
}

// verifySignedHeadersCoverage checks x-amz-* headers, the vector search mode
// header and the one that has an archive unpacked against SignedHeaders. AWS SigV4
// requires every x-amz-* header present in the request to be covered by the
// signature; without this check a presigned-URL holder can add unsigned headers
// (ACL, tagging, storage class, user metadata, encryption options, object lock)
// that the server still persists to object metadata. Host has to be signed as well.
func verifySignedHeadersCoverage(r *http.Request, signedHeaders []string, isPresigned bool) s3err.ErrorCode {
	// The names are compared as extractSignedHeaders does, for what it took from the
	// request is what is signed. strings.ToLower makes ASCII of some other letters.
	signedSet := make(map[string]struct{}, len(signedHeaders))
	for _, h := range signedHeaders {
		signedSet[http.CanonicalHeaderKey(h)] = struct{}{}
	}
	if _, ok := signedSet["Host"]; !ok {
		glog.V(2).Infof("reject %s %s: host not in SignedHeaders", r.Method, r.URL.Path)
		return s3err.ErrUnsignedHeaders
	}
	var queryHeaders http.Header
	if isPresigned && takesPresignedQueryHeaders(r) {
		queryHeaders = presignedQueryHeaders(r)
	}
	for name := range r.Header {
		lower := strings.ToLower(name)
		if !strings.HasPrefix(lower, "x-amz-") && lower != s3_constants.SeaweedFSVectorSearchMode && !strings.EqualFold(name, s3_constants.SeaweedFSExtract) {
			continue
		}
		if _, ok := signedSet[name]; ok {
			continue
		}
		if lower == sigV4PayloadHashHeader {
			continue
		}
		if isPresigned {
			// A header repeating a signed query value adds nothing.
			if values, ok := queryHeaders[name]; ok && sameHeaderValues(name, values, r.Header[name]) {
				continue
			}
			if _, exempt := presignedSigV4ProtocolHeaders[lower]; exempt {
				continue
			}
			if _, exempt := presignedUnsignedSSECHeaders[lower]; exempt {
				continue
			}
		}
		glog.V(2).Infof("reject %s %s: unsigned header %q not in SignedHeaders", r.Method, r.URL.Path, name)
		return s3err.ErrSignatureDoesNotMatch
	}
	return s3err.ErrNone
}

// sameHeaderValues compares a header with the query values of that name, which are
// signed in sorted order only. The header is settled already (settleHeaderLines).
func sameHeaderValues(name string, queryValues, sent []string) bool {
	queryValues = slices.Clone(queryValues)
	for i, value := range queryValues {
		queryValues[i] = strings.Trim(value, " \t")
	}
	if len(queryValues) > 1 && isListHeader(name) {
		queryValues = strings.Split(strings.Join(queryValues, ","), ",")
		sent = strings.Split(strings.Join(sent, ","), ",")
	}
	return slices.Equal(slices.Sorted(slices.Values(queryValues)), slices.Sorted(slices.Values(sent)))
}

// Verify if extracted signed headers are not properly signed.
func extractSignedHeaders(signedHeaders []string, r *http.Request, externalHost string) (http.Header, s3err.ErrorCode) {
	reqHeaders := r.Header
	// If no signed headers are provided, then return an error.
	if len(signedHeaders) == 0 {
		return nil, s3err.ErrMissingFields
	}
	extractedSignedHeaders := make(http.Header)
	// The client can name host any number of times, before its signature is checked.
	hostHeaderValue := extractHostHeader(r, externalHost)
	for _, header := range signedHeaders {
		// `host` is not a case-sensitive header, unlike other headers such as `x-amz-date`.
		if strings.ToLower(header) == "host" {
			extractedSignedHeaders[header] = []string{hostHeaderValue}
			continue
		}
		// The Go server strips Content-Length into r.ContentLength; clients do
		// sign it, so rebuild the value the same way the client saw it.
		if strings.EqualFold(header, "content-length") && r.ContentLength >= 0 {
			extractedSignedHeaders[header] = []string{strconv.FormatInt(r.ContentLength, 10)}
			continue
		}
		// For all other headers we need to find them in the HTTP headers and copy them over.
		// We skip non-existent headers to be compatible with AWS signatures.
		if values, ok := reqHeaders[http.CanonicalHeaderKey(header)]; ok {
			extractedSignedHeaders[header] = values
		}
	}
	return extractedSignedHeaders, s3err.ErrNone
}

// extractHostHeader returns the most likely host header value for signature verification.
func extractHostHeader(r *http.Request, externalHost string) string {
	return extractHostHeaderCandidates(r, externalHost)[0]
}

// extractHostHeaderCandidates returns the host values the client may have signed, most
// likely first. externalHost (from s3.externalUrl) leads when set, but the hosts derived
// from X-Forwarded-* headers or the request Host still follow it, so clients that reach
// the gateway directly rather than through the proxy keep verifying.
// When X-Forwarded-Host carries no port, the true client port is ambiguous: a proxy that
// kept the Host header makes the r.Host port right, one that rewrote it makes
// X-Forwarded-Port right, and a client on the scheme's default port signed no port at all.
func extractHostHeaderCandidates(r *http.Request, externalHost string) []string {
	var candidates []string
	if externalHost != "" {
		candidates = append(candidates, externalHost)
	}

	forwardedHost := r.Header.Get("X-Forwarded-Host")
	forwardedPort := r.Header.Get("X-Forwarded-Port")
	forwardedProto := r.Header.Get("X-Forwarded-Proto")

	// X-Forwarded-Proto and X-Forwarded-Port can be comma-separated lists when there are multiple proxies.
	// Use only the first value (first-hop).
	if comma := strings.Index(forwardedPort, ","); comma != -1 {
		forwardedPort = strings.TrimSpace(forwardedPort[:comma])
	}
	if comma := strings.Index(forwardedProto, ","); comma != -1 {
		forwardedProto = strings.TrimSpace(forwardedProto[:comma])
	}

	// Determine effective scheme for default port stripping.
	// Precedence: X-Forwarded-Proto > r.TLS > r.URL.Scheme > "http"
	scheme := "http"
	if r.URL.Scheme != "" {
		scheme = r.URL.Scheme
	}
	if r.TLS != nil {
		scheme = "https"
	}
	if forwardedProto != "" {
		scheme = forwardedProto
	}

	var host string
	var ports []string
	if forwardedHost != "" {
		// X-Forwarded-Host can be a comma-separated list of hosts when there are multiple proxies.
		// Use only the first host in the list and trim spaces for robustness.
		if comma := strings.Index(forwardedHost, ","); comma != -1 {
			host = strings.TrimSpace(forwardedHost[:comma])
		} else {
			host = strings.TrimSpace(forwardedHost)
		}

		// If the host itself contains a port, it should take precedence
		if h, p, err := net.SplitHostPort(host); err == nil {
			host = h
			ports = []string{p}
		} else {
			// SplitHostPort unbrackets IPv6 hosts, so unbracket the forwarded host to match
			if rh, rp, err := net.SplitHostPort(r.Host); err == nil && rh == strings.Trim(host, "[]") {
				ports = append(ports, rp)
			}
			if forwardedPort != "" {
				ports = append(ports, forwardedPort)
			}
			ports = append(ports, "")
		}
	} else {
		host = r.Host
		if host == "" {
			host = r.URL.Host
		}

		// If the host already contains a port, use it.
		// Otherwise, if X-Forwarded-Port is set, use it.
		if h, p, err := net.SplitHostPort(host); err == nil {
			host = h
			ports = []string{p}
		} else {
			if forwardedPort != "" {
				ports = append(ports, forwardedPort)
			}
			ports = append(ports, "")
		}
	}

	for _, port := range ports {
		candidate := joinSignedHost(host, port, scheme)
		if !slices.Contains(candidates, candidate) {
			candidates = append(candidates, candidate)
		}
	}
	return candidates
}

func bucketFromVirtualHost(host, domainConfig string) (string, bool) {
	if domainConfig == "" {
		return "", false
	}
	host = strings.ToLower(host)
	hostWithoutPort := host
	if hh, _, err := net.SplitHostPort(host); err == nil {
		hostWithoutPort = hh
	}
	// The router matches a domain that names a port against the full host:port.
	hostFor := func(domain string) string {
		if strings.Contains(domain, ":") {
			return host
		}
		return hostWithoutPort
	}
	pathStyleDomains, virtualHostDomains := classifyDomainNames(strings.Split(domainConfig, ","))
	for _, domain := range pathStyleDomains {
		domain = strings.ToLower(strings.TrimSpace(domain))
		if hostFor(domain) == domain {
			return "", false
		}
	}
	for _, domain := range virtualHostDomains {
		domain = strings.ToLower(strings.TrimSpace(domain))
		h := hostFor(domain)
		suffix := "." + domain
		if strings.HasSuffix(h, suffix) {
			bucket := h[:len(h)-len(suffix)]
			if bucket != "" {
				return bucket, true
			}
		}
	}
	return "", false
}

type virtualHostRouteKey struct{}

// markVirtualHostRoute records that the router took the bucket from the Host header.
func markVirtualHostRoute(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), virtualHostRouteKey{}, true)))
	})
}

func isVirtualHostRoute(r *http.Request) bool {
	marked, _ := r.Context().Value(virtualHostRouteKey{}).(bool)
	return marked
}

// signedHostAddressesRoute reports whether the matched route serves what the signer
// addressed: one path names different resources in path style, under a virtual host
// and on a route without a bucket.
func (iam *IdentityAccessManagement) signedHostAddressesRoute(r *http.Request, signedHost string, authInfo *v4AuthInfo) bool {
	// The canonical request holds the trimmed value.
	signedHost = strings.TrimSpace(signedHost)
	signedBucket, signedVirtualHost := bucketFromVirtualHost(signedHost, iam.hostNamesOf(r).domains)
	routedBucket, _ := s3_constants.GetBucketAndObject(r)
	switch {
	case routedBucket == "" && (authInfo.Service != "s3" || mux.CurrentRoute(r) == nil): // or never routed
		return true
	case routedBucket == "" && authInfo.IsPresigned:
		// ListBuckets is the only S3 operation without a bucket.
		return !signedVirtualHost && r.Method == http.MethodGet && r.URL.Path == "/"
	case routedBucket == "":
		// Catalog clients sign for s3 too, and their host may be below the domain.
		return !signedVirtualHost || r.URL.Path != "/"
	case !isVirtualHostRoute(r):
		return !signedVirtualHost
	case signedVirtualHost:
		return signedBucket == routedBucket
	}
	// A signed host leaves out port 80 or 443, which the domain may name.
	host, port, err := net.SplitHostPort(r.Host)
	return err == nil && signedHost == host && (port == "80" || port == "443")
}

// joinSignedHost renders host:port the way AWS SDKs sign it: default ports are stripped
// to match SanitizeHostForHeader, and bare IPv6 addresses lose their brackets.
// Reference: https://github.com/aws/aws-sdk-go-v2/blob/main/aws/signer/internal/v4/host.go
func joinSignedHost(host, port, scheme string) string {
	if port != "" && !isDefaultPort(scheme, port) {
		// Strip existing brackets before calling JoinHostPort, which automatically adds
		// brackets for IPv6 addresses. This prevents double-bracketing like [[::1]]:8080.
		host = strings.Trim(host, "[]")
		return net.JoinHostPort(host, port)
	}

	if strings.Contains(host, ":") {
		return strings.Trim(host, "[]")
	}
	return host
}

// isDefaultPort returns true if the given port is the default for the scheme.
func isDefaultPort(scheme, port string) bool {
	switch port {
	case "80":
		return strings.EqualFold(scheme, "http")
	case "443":
		return strings.EqualFold(scheme, "https")
	default:
		return false
	}
}

// getScope generate a string of a specific date, an AWS region, and a service.
func getScope(t time.Time, region string, service string) string {
	scope := strings.Join([]string{
		t.Format(yyyymmdd),
		region,
		service,
		"aws4_request",
	}, "/")
	return scope
}

// getCanonicalRequest generate a canonical request of style
//
// canonicalRequest =
//
//	<HTTPMethod>\n
//	<CanonicalURI>\n
//	<CanonicalQueryString>\n
//	<CanonicalHeaders>\n
//	<SignedHeaders>\n
//	<HashedPayload>
func getCanonicalRequest(extractedSignedHeaders http.Header, payload, queryStr, urlPath, method string, trim func(string) string) string {
	rawQuery := strings.Replace(queryStr, "+", "%20", -1)
	encodedPath := encodePath(urlPath)
	canonicalRequest := strings.Join([]string{
		method,
		encodedPath,
		rawQuery,
		getCanonicalHeaders(extractedSignedHeaders, trim),
		getSignedHeaders(extractedSignedHeaders),
		payload,
	}, "\n")
	return canonicalRequest
}

// getStringToSign a string based on selected query values.
func getStringToSign(canonicalRequest string, t time.Time, scope string) string {
	stringToSign := signV4Algorithm + "\n" + t.Format(iso8601Format) + "\n"
	stringToSign = stringToSign + scope + "\n"
	stringToSign = stringToSign + getSHA256Hash([]byte(canonicalRequest))
	return stringToSign
}

// getSHA256Hash returns hex-encoded SHA256 hash of the input data.
func getSHA256Hash(data []byte) string {
	hash := sha256.Sum256(data)
	return hex.EncodeToString(hash[:])
}

// sumHMAC calculate hmac between two input byte array.
func sumHMAC(key []byte, data []byte) []byte {
	hash := hmac.New(sha256.New, key)
	hash.Write(data)
	return hash.Sum(nil)
}

// getSigningKey hmac seed to calculate final signature.
func getSigningKey(secretKey string, time string, region string, service string) []byte {
	date := sumHMAC([]byte("AWS4"+secretKey), []byte(time))
	regionBytes := sumHMAC(date, []byte(region))
	serviceBytes := sumHMAC(regionBytes, []byte(service))
	signingKey := sumHMAC(serviceBytes, []byte("aws4_request"))
	return signingKey
}

// getCanonicalHeaders generate a list of request headers with their values
func getCanonicalHeaders(signedHeaders http.Header, trim func(string) string) string {
	var headers []string
	vals := make(http.Header)
	for k, vv := range signedHeaders {
		vals[strings.ToLower(k)] = vv
	}
	for k := range vals {
		headers = append(headers, k)
	}
	sort.Strings(headers)

	var buf bytes.Buffer
	for _, k := range headers {
		buf.WriteString(k)
		buf.WriteByte(':')
		for idx, v := range vals[k] {
			if idx > 0 {
				buf.WriteByte(',')
			}
			buf.WriteString(canonicalHeaderValue(k, v, trim))
		}
		buf.WriteByte('\n')
	}
	return buf.String()
}

// SigV4 clients disagree on Trimall for whitespace other than the ASCII space,
// so a signature is checked against each client's form in turn.
var signV4HeaderValueTrims = []func(string) string{signV4TrimAll, signV4TrimAllASCIIWhitespace, signV4TrimAllWhitespace}

// signV4TrimAll compresses sequential ASCII spaces in a header value to one and
// trims leading and trailing whitespace, as the AWS SDK for Go v2 does.
func signV4TrimAll(input string) string {
	return strings.TrimSpace(strings.Join(strings.FieldsFunc(input, func(r rune) bool { return r == ' ' }), " "))
}

// signV4TrimAllASCIIWhitespace turns every run of spaces and tabs into a single
// space and keeps other whitespace, as the AWS SDK for Java does.
func signV4TrimAllASCIIWhitespace(input string) string {
	return strings.Join(strings.FieldsFunc(input, func(r rune) bool { return r == ' ' || r == '\t' }), " ")
}

// signV4TrimAllWhitespace turns every run of whitespace into a single space and
// trims the edges, as botocore does.
func signV4TrimAllWhitespace(input string) string {
	return strings.Join(strings.Fields(input), " ")
}

// getSignedHeaders generate a string i.e alphabetically sorted, semicolon-separated list of lowercase request header names
func getSignedHeaders(signedHeaders http.Header) string {
	var headers []string
	for k := range signedHeaders {
		headers = append(headers, strings.ToLower(k))
	}
	sort.Strings(headers)
	return strings.Join(headers, ";")
}

// if object matches reserved string, no need to encode them
var reservedObjectNames = regexp.MustCompile("^[a-zA-Z0-9-_.~/]+$")

// pathHexTable is used for manual percent-encoding in encodePath to avoid
// the allocations of hex.EncodeToString + strings.ToUpper.
const pathHexTable = "0123456789ABCDEF"

// isPathUnreservedChar reports whether s is an RFC 3986 §2.3 unreserved
// character (or '/') that does not need percent-encoding in an object path.
func isPathUnreservedChar(s rune) bool {
	return 'A' <= s && s <= 'Z' ||
		'a' <= s && s <= 'z' ||
		'0' <= s && s <= '9' ||
		s == '-' || s == '_' || s == '.' || s == '~' || s == '/'
}

// encodePath encodes the strings from UTF-8 byte representations to HTML hex escape sequences
//
// This is necessary since regular url.Parse() and url.Encode() functions do not support UTF-8
// non english characters cannot be parsed due to the nature in which url.Encode() is written
//
// This function on the other hand is a direct replacement for url.Encode() technique to support
// pretty much every UTF-8 character.
func encodePath(pathName string) string {
	// Fast path: if every character is unreserved, the encoded form equals the
	// input, so return it unchanged with zero allocation. This is the common
	// case for ASCII object keys and avoids the regexp engine on the SigV4 hot
	// path, where encodePath runs on every authenticated request.
	needEncode := false
	for _, s := range pathName {
		if !isPathUnreservedChar(s) {
			needEncode = true
			break
		}
	}
	if !needEncode {
		return pathName
	}

	// Slow path: preallocated Builder + manual hex encoding.
	var buf strings.Builder
	buf.Grow(len(pathName) * 3) // encoded form is at most 3x the byte length
	for _, s := range pathName {
		if isPathUnreservedChar(s) { // §2.3 Unreserved characters (mark)
			buf.WriteRune(s)
		} else {
			runeLen := utf8.RuneLen(s)
			if runeLen < 0 {
				return pathName
			}
			var u [utf8.UTFMax]byte
			utf8.EncodeRune(u[:], s)
			for _, r := range u[:runeLen] {
				buf.WriteByte('%')
				buf.WriteByte(pathHexTable[r>>4])
				buf.WriteByte(pathHexTable[r&0x0f])
			}
		}
	}
	return buf.String()
}

// getSignature final signature in hexadecimal form.
func getSignature(signingKey []byte, stringToSign string) string {
	return hex.EncodeToString(sumHMAC(signingKey, []byte(stringToSign)))
}

// compareSignatureV4 returns true if and only if both signatures
// are equal. The signatures are expected to be hex-encoded strings
// according to the AWS S3 signature V4 spec.
func compareSignatureV4(sig1, sig2 string) bool {
	// The CTC using []byte(str) works because the hex encoding doesn't use
	// non-ASCII characters. Otherwise, we'd need to convert the strings to
	// a []rune of UTF-8 characters.
	return subtle.ConstantTimeCompare([]byte(sig1), []byte(sig2)) == 1
}
