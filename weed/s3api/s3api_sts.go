package s3api

// This file provides STS (Security Token Service) HTTP endpoints for AWS SDK compatibility.
// It exposes AssumeRoleWithWebIdentity as an HTTP endpoint that can be used with
// AWS SDKs to obtain temporary credentials using OIDC/JWT tokens.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/iam/ldap"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/iam/utils"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/util/request_id"
)

// STS API constants matching AWS STS specification
const (
	stsAPIVersion       = "2011-06-15"
	stsAction           = "Action"
	stsVersion          = "Version"
	stsWebIdentityToken = "WebIdentityToken"
	stsRoleArn          = "RoleArn"
	stsRoleSessionName  = "RoleSessionName"
	stsDurationSeconds  = "DurationSeconds"

	// STS Action names
	actionAssumeRole                 = "AssumeRole"
	actionAssumeRoleWithWebIdentity  = "AssumeRoleWithWebIdentity"
	actionAssumeRoleWithLDAPIdentity = "AssumeRoleWithLDAPIdentity"
	actionGetCallerIdentity          = "GetCallerIdentity"
	actionGetFederationToken         = "GetFederationToken"

	// GetFederationToken-specific parameters
	stsFederationName = "Name"

	// LDAP parameter names
	stsLDAPUsername     = "LDAPUsername"
	stsLDAPPassword     = "LDAPPassword"
	stsLDAPProviderName = "LDAPProviderName"
)

// federationNameRegex validates the Name parameter for GetFederationToken per AWS spec
var federationNameRegex = regexp.MustCompile(`^[\w+=,.@-]+$`)

// roleSessionNameRegex validates RoleSessionName per AWS spec.
// Same character class as federation Name, but the length bounds differ
// (RoleSessionName is 2..64).
var roleSessionNameRegex = regexp.MustCompile(`^[\w+=,.@-]+$`)

const (
	minRoleSessionNameLen = 2
	maxRoleSessionNameLen = 64
)

// validateRoleSessionName enforces the AWS RoleSessionName contract:
// length 2..64, characters [\w+=,.@-]+. Returns the STS error code and a
// descriptive error suitable for callers to surface to the caller.
func validateRoleSessionName(name string) (STSErrorCode, error) {
	if name == "" {
		return STSErrMissingParameter, fmt.Errorf("RoleSessionName is required")
	}
	if len(name) < minRoleSessionNameLen || len(name) > maxRoleSessionNameLen {
		return STSErrInvalidParameterValue,
			fmt.Errorf("RoleSessionName must be between %d and %d characters", minRoleSessionNameLen, maxRoleSessionNameLen)
	}
	if !roleSessionNameRegex.MatchString(name) {
		return STSErrInvalidParameterValue,
			fmt.Errorf(`RoleSessionName contains invalid characters; allowed: [\w+=,.@-]`)
	}
	return "", nil
}

// STS duration constants (AWS specification)
const (
	minDurationSeconds               = int64(900)    // 15 minutes
	maxDurationSeconds               = int64(43200)  // 12 hours (AssumeRole)
	defaultFederationDurationSeconds = int64(43200)  // 12 hours (GetFederationToken default)
	maxFederationDurationSeconds     = int64(129600) // 36 hours (GetFederationToken max)
)

// AWS limits inline session policies to 2048 characters for AssumeRole,
// AssumeRoleWithWebIdentity, and AssumeRoleWithSAML. PackedPolicySize is
// returned as a percentage of that budget so callers can detect how close
// they are to the limit.
const sessionPolicyBudgetBytes = 2048

// computePackedPolicySize returns the inline session policy size as a
// percentage of the per-action budget, or nil when no session policy was
// provided. Output is bounded to [0, 100] for AWS-compat reporting; the
// actual policy size validation happens upstream in NormalizeSessionPolicy.
func computePackedPolicySize(policyJSON string) *int64 {
	if policyJSON == "" {
		return nil
	}
	pct := int64(len(policyJSON)) * 100 / sessionPolicyBudgetBytes
	if pct > 100 {
		pct = 100
	}
	return &pct
}

// stsRequestBodyLimit leaves room for all parameters at their longest, URL-encoded.
const stsRequestBodyLimit = 256 << 10

// stsParameterLimits has the longest values that AWS takes, and a bound for those
// that AWS does not have. The limits of Policy, Name and RoleSessionName are checked
// with the rest of their format.
var stsParameterLimits = map[string]int{
	"WebIdentityToken": 20000,
	"RoleArn":          2048,
	"ExternalId":       1224,
	"LDAPUsername":     4096,
	"LDAPPassword":     4096,
}

// parseDurationSecondsWithBounds parses and validates the DurationSeconds parameter
// against the given min and max bounds. Returns nil if the parameter is not provided.
func parseDurationSecondsWithBounds(r *http.Request, minSec, maxSec int64) (*int64, STSErrorCode, error) {
	dsStr := r.FormValue("DurationSeconds")
	if dsStr == "" {
		return nil, "", nil
	}

	ds, err := strconv.ParseInt(dsStr, 10, 64)
	if err != nil {
		return nil, STSErrInvalidParameterValue, fmt.Errorf("invalid DurationSeconds: %w", err)
	}

	if ds < minSec || ds > maxSec {
		return nil, STSErrInvalidParameterValue,
			fmt.Errorf("DurationSeconds must be between %d and %d seconds", minSec, maxSec)
	}

	return &ds, "", nil
}

// parseDurationSeconds parses DurationSeconds for AssumeRole (15 min to MaxSessionLength)
func (h *STSHandlers) parseDurationSeconds(r *http.Request) (*int64, STSErrorCode, error) {
	maxSec := maxDurationSeconds
	if h.stsService != nil && h.stsService.Config != nil && h.stsService.Config.MaxSessionLength.Duration > 0 {
		configuredMax := int64(h.stsService.Config.MaxSessionLength.Duration / time.Second)
		if configuredMax >= minDurationSeconds {
			maxSec = configuredMax
		}
	}
	return parseDurationSecondsWithBounds(r, minDurationSeconds, maxSec)
}

// federationLimit is the longest session that GetFederationToken issues: that of
// AWS, or the configured maxSessionLength if it is shorter.
func (h *STSHandlers) federationLimit() time.Duration {
	limit := time.Duration(maxFederationDurationSeconds) * time.Second
	if h.stsService != nil && h.stsService.Config != nil {
		if configured, ok := h.stsService.Config.ConfiguredMaxSessionLength(); ok {
			limit = min(limit, configured)
		}
	}
	return limit
}

// sessionExpiration is the end of a session that starts now. It is not later than
// that of the key that the request is signed with, which is returned as well. For a
// session, that is the key it goes back to: it can get a next one that ends later.
func sessionExpiration(ctx context.Context, duration time.Duration) (expiration, keyEnd time.Time) {
	if caller := sts.CallerSession(ctx); caller != nil {
		keyEnd = caller.KeyExpiresAt
	} else if expiresAt := s3_constants.CredentialExpirationFromContext(ctx); expiresAt > 0 {
		keyEnd = time.Unix(expiresAt, 0)
	}
	expiration = time.Now().Add(duration)
	if !keyEnd.IsZero() && keyEnd.Before(expiration) {
		expiration = keyEnd
	}
	return expiration, keyEnd
}

// Removed generateSecureCredentials - now using STS service's JWT token generation
// The STS service generates proper JWT tokens with embedded claims that can be validated
// across distributed instances without shared state.

// STSHandlers provides HTTP handlers for STS operations
type STSHandlers struct {
	stsService *sts.STSService
	iam        *IdentityAccessManagement
}

// NewSTSHandlers creates a new STSHandlers instance
func NewSTSHandlers(stsService *sts.STSService, iam *IdentityAccessManagement) *STSHandlers {
	return &STSHandlers{
		stsService: stsService,
		iam:        iam,
	}
}

func (h *STSHandlers) getAccountID() string {
	if h.stsService != nil && h.stsService.Config != nil && h.stsService.Config.AccountId != "" {
		return h.stsService.Config.AccountId
	}
	return defaultAccountID
}

// callerPrincipalArn resolves the identity's principal ARN, synthesizing the
// canonical user ARN when one was not set (e.g. legacy static identities) so
// trust policies that name a concrete principal still match.
func (h *STSHandlers) callerPrincipalArn(identity *Identity) string {
	if identity.PrincipalArn != "" {
		return identity.PrincipalArn
	}
	return fmt.Sprintf("arn:aws:iam::%s:user/%s", h.getAccountID(), identity.Name)
}

// policyARN returns the ARN by which the policies of a caller are asked about a user or a
// role. It has the account that the role is stored with, or else that of this server,
// whichever one the request has.
func (h *STSHandlers) policyARN(ctx context.Context, arn string) (string, error) {
	if name := utils.ExtractUserNameFromPrincipal(arn); name != "" {
		return fmt.Sprintf("arn:aws:iam::%s:user/%s", h.getAccountID(), name), nil
	}
	name := utils.ExtractRoleNameFromArn(arn)
	if name == "" {
		return arn, nil
	}
	account := h.getAccountID()
	if provider, ok := h.iam.iamIntegration.(IAMManagerProvider); ok && provider.GetIAMManager() != nil {
		role, err := provider.GetIAMManager().GetRole(ctx, name)
		if err != nil {
			return "", err
		}
		if stored := utils.ParseRoleARN(role.RoleArn).AccountID; stored != "" && stored != defaultAccountID {
			account = stored
		}
	}
	return fmt.Sprintf("arn:aws:iam::%s:role/%s", account, name), nil
}

// assumeRoleWithWebIdentity dispatches the request through the IAMManager
// wrapper when one is wired so its cross-account provider scope check and
// per-role MaxSessionDuration clamp run for the public AWS-SDK path. Without
// this dispatch, both checks are silently skipped because they live on the
// IAMManager, not on the bare STS service.
func (h *STSHandlers) assumeRoleWithWebIdentity(ctx context.Context, request *sts.AssumeRoleWithWebIdentityRequest) (*sts.AssumeRoleResponse, error) {
	if h.iam != nil && h.iam.iamIntegration != nil {
		if provider, ok := h.iam.iamIntegration.(IAMManagerProvider); ok {
			if mgr := provider.GetIAMManager(); mgr != nil {
				return mgr.AssumeRoleWithWebIdentity(ctx, request)
			}
		}
	}
	return h.stsService.AssumeRoleWithWebIdentity(ctx, request)
}

// HandleSTSRequest is the main entry point for STS requests
// It routes requests based on the Action parameter
func (h *STSHandlers) HandleSTSRequest(w http.ResponseWriter, r *http.Request) {
	r = s3_constants.EnsureIdentityHolder(r) // for the end of the key
	// The STS routes have no Auth wrapper that does this.
	scrubInternalHeaders(r)
	r, _ = request_id.Ensure(r)
	body, err := readRequestBody(r, stsRequestBodyLimit)
	if err != nil {
		h.writeSTSErrorResponse(w, r, STSErrInvalidParameterValue, err)
		return
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	if err := r.ParseForm(); err != nil {
		h.writeSTSErrorResponse(w, r, STSErrInvalidParameterValue, err)
		return
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	for name, limit := range stsParameterLimits {
		if utf8.RuneCountInString(r.Form.Get(name)) > limit {
			h.writeSTSErrorResponse(w, r, STSErrInvalidParameterValue, fmt.Errorf("%s must not be longer than %d characters", name, limit))
			return
		}
	}

	// Validate API version
	version := r.Form.Get(stsVersion)
	if version != "" && version != stsAPIVersion {
		h.writeSTSErrorResponse(w, r, STSErrInvalidParameterValue,
			fmt.Errorf("invalid STS API version %s, expecting %s", version, stsAPIVersion))
		return
	}

	// Route based on action
	action := r.Form.Get(stsAction)
	switch action {
	case actionAssumeRole, actionGetCallerIdentity, actionGetFederationToken:
		if errCode, err := checkSignedForm(r, body); err != nil {
			h.writeSTSErrorResponse(w, r, errCode, err)
			return
		}
	}
	switch action {
	case actionAssumeRole:
		h.handleAssumeRole(w, r)
	case actionAssumeRoleWithWebIdentity:
		h.handleAssumeRoleWithWebIdentity(w, r)
	case actionAssumeRoleWithLDAPIdentity:
		h.handleAssumeRoleWithLDAPIdentity(w, r)
	case actionGetCallerIdentity:
		h.handleGetCallerIdentity(w, r)
	case actionGetFederationToken:
		h.handleGetFederationToken(w, r)
	default:
		h.writeSTSErrorResponse(w, r, STSErrInvalidAction,
			fmt.Errorf("unsupported action: %s", action))
	}
}

// checkSignedForm refuses a body that is not the one the signature is for. The
// handlers verify the signature itself, and refuse a request without one.
func checkSignedForm(r *http.Request, body []byte) (STSErrorCode, error) {
	authInfo, errCode := extractV4AuthInfo(r)
	if errCode == s3err.ErrNone {
		errCode = hashUndeclaredPayload(r, authInfo)
	}
	switch errCode {
	case s3err.ErrNone:
	case s3err.ErrAuthHeaderEmpty, s3err.ErrSignatureVersionNotSupported:
		return "", nil
	default:
		return STSErrAccessDenied, fmt.Errorf("invalid AWS signature: %v", errCode)
	}
	signed, _ := decodeContentSha256(authInfo.HashedPayload)
	if sum := sha256.Sum256(body); (signed != nil || len(body) > 0) && !bytes.Equal(sum[:], signed) {
		return STSErrAccessDenied, errors.New("the signature does not cover the request body")
	}
	// Content-Type may be unsigned, and with another one the signed fields are not read.
	if len(body) > 0 && len(r.PostForm) == 0 {
		return STSErrInvalidParameterValue, errors.New("the request body is not a form")
	}
	return "", nil
}

// withTrustConditions hands the condition keys of a request for a role to the
// role's trust policy, and those of what it asks for to the policies of the caller
// as well. selfSessionUser is the user if one signed the request with a session it
// assumed for itself, whose ARN does not name it.
func (h *STSHandlers) withTrustConditions(r *http.Request, selfSessionUser string) *http.Request {
	conditions, requested := h.iam.trustConditions(r), make(map[string][]string)
	for _, parameter := range []string{"ExternalId", "RoleSessionName", "DurationSeconds"} {
		if value := r.FormValue(parameter); value != "" {
			conditions["sts:"+parameter] = value
			requested["sts:"+parameter] = []string{value}
		}
	}
	if selfSessionUser != "" {
		conditions["aws:username"] = selfSessionUser
	}
	ctx := context.WithValue(r.Context(), vectorIAMConditionsKey{}, requested)
	return r.WithContext(sts.WithTrustRequest(ctx, conditions))
}

// trustConditions returns the condition keys of a request that do not depend on
// what it asks for.
func (iam *IdentityAccessManagement) trustConditions(r *http.Request) map[string]interface{} {
	if iam != nil {
		if s3iam, ok := iam.iamIntegration.(*S3IAMIntegration); ok {
			return s3iam.extractRequestContext(r)
		}
	}
	return make(map[string]interface{})
}

// handleAssumeRoleWithWebIdentity handles the AssumeRoleWithWebIdentity API action
func (h *STSHandlers) handleAssumeRoleWithWebIdentity(w http.ResponseWriter, r *http.Request) {
	r = h.withTrustConditions(r, "")
	ctx := r.Context()

	// Extract parameters from form (supports both query and POST body)
	roleArn := r.FormValue("RoleArn")
	webIdentityToken := r.FormValue("WebIdentityToken")
	roleSessionName := r.FormValue("RoleSessionName")

	// Validate required parameters
	if webIdentityToken == "" {
		h.writeSTSErrorResponse(w, r, STSErrMissingParameter,
			fmt.Errorf("WebIdentityToken is required"))
		return
	}

	// RoleArn is intentionally optional here: claim-based policy mode
	// (Phase 3b) advertises that callers MAY omit RoleArn so the STS
	// service derives the assumed-role ARN from the configured policy
	// claim. The bare-STS path validates this — when the IDP isn't
	// configured for claim-based mode (or fails to emit policies) it
	// returns a precise error that this handler maps to the right STS
	// error code below.

	if errCode, err := validateRoleSessionName(roleSessionName); err != nil {
		h.writeSTSErrorResponse(w, r, errCode, err)
		return
	}

	// Parse and validate DurationSeconds using helper
	durationSeconds, errCode, err := h.parseDurationSeconds(r)
	if err != nil {
		h.writeSTSErrorResponse(w, r, errCode, err)
		return
	}

	// Check if STS service is initialized
	if h.stsService == nil || !h.stsService.IsInitialized() {
		h.writeSTSErrorResponse(w, r, STSErrSTSNotReady,
			fmt.Errorf("STS service not initialized"))
		return
	}

	sessionPolicyJSON, err := sts.NormalizeSessionPolicy(r.FormValue("Policy"))
	if err != nil {
		h.writeSTSErrorResponse(w, r, STSErrMalformedPolicyDocument,
			fmt.Errorf("invalid Policy document: %w", err))
		return
	}

	var sessionPolicyPtr *string
	if sessionPolicyJSON != "" {
		sessionPolicyPtr = &sessionPolicyJSON
	}

	// Build request for STS service
	request := &sts.AssumeRoleWithWebIdentityRequest{
		RoleArn:          roleArn,
		WebIdentityToken: webIdentityToken,
		RoleSessionName:  roleSessionName,
		DurationSeconds:  durationSeconds,
		Policy:           sessionPolicyPtr,
	}

	// Prefer the IAMManager wrapper so the cross-account provider scope
	// (enforceProviderAccountScope) and per-role MaxSessionDuration clamp
	// run for SDK callers too. Falling back to the bare STS service keeps
	// embedded test setups (no IAM integration wired) working.
	response, err := h.assumeRoleWithWebIdentity(ctx, request)
	if err != nil {
		glog.V(2).Infof("AssumeRoleWithWebIdentity failed: %v", err)

		// Use typed errors for robust error checking
		// This decouples HTTP layer from service implementation details
		errCode := STSErrAccessDenied
		if errors.Is(err, sts.ErrTypedRoleAssumptionDenied) {
			// One answer, as in AWS: only the log tells whether the role exists.
			glog.V(0).Infof("AssumeRoleWithWebIdentity of %q: %v", roleArn, err)
			err = fmt.Errorf("Not authorized to perform %s", sts.ActionAssumeRoleWithWebIdentity)
		} else if errors.Is(err, sts.ErrTypedInternal) {
			glog.Errorf("AssumeRoleWithWebIdentity of %q: %v", roleArn, err)
			errCode, err = STSErrInternalError, errors.New("the role cannot be loaded")
		} else if errors.Is(err, sts.ErrTypedTokenExpired) {
			errCode = STSErrExpiredToken
		} else if errors.Is(err, sts.ErrTypedInvalidToken) {
			errCode = STSErrInvalidParameterValue
		} else if errors.Is(err, sts.ErrTypedInvalidIssuer) {
			errCode = STSErrInvalidParameterValue
		} else if errors.Is(err, sts.ErrTypedInvalidAudience) {
			errCode = STSErrInvalidParameterValue
		} else if errors.Is(err, sts.ErrTypedMissingClaims) {
			errCode = STSErrInvalidParameterValue
		}

		h.writeSTSErrorResponse(w, r, errCode, err)
		return
	}

	// Build and return XML response
	xmlResponse := &AssumeRoleWithWebIdentityResponse{
		Result: WebIdentityResult{
			Credentials: STSCredentials{
				AccessKeyId:     response.Credentials.AccessKeyId,
				SecretAccessKey: response.Credentials.SecretAccessKey,
				SessionToken:    response.Credentials.SessionToken,
				Expiration:      response.Credentials.Expiration.Format(time.RFC3339),
			},
			SubjectFromWebIdentityToken: response.AssumedRoleUser.Subject,
			PackedPolicySize:            computePackedPolicySize(sessionPolicyJSON),
		},
	}
	xmlResponse.ResponseMetadata.RequestId = request_id.GetFromRequest(r)

	s3err.WriteXMLResponse(w, r, http.StatusOK, xmlResponse)
}

// handleAssumeRole handles the AssumeRole API action
// This requires AWS Signature V4 authentication
// Inline session policies (Policy parameter) are supported for AssumeRole,
// AssumeRoleWithWebIdentity, and AssumeRoleWithLDAPIdentity.
func (h *STSHandlers) handleAssumeRole(w http.ResponseWriter, r *http.Request) {
	// Extract parameters from form
	roleArn := r.FormValue("RoleArn")
	roleSessionName := r.FormValue("RoleSessionName")

	// Validate required parameters
	// RoleArn is optional to support S3-compatible clients that omit it

	if errCode, err := validateRoleSessionName(roleSessionName); err != nil {
		h.writeSTSErrorResponse(w, r, errCode, err)
		return
	}

	// Parse and validate DurationSeconds using helper
	durationSeconds, errCode, err := h.parseDurationSeconds(r)
	if err != nil {
		h.writeSTSErrorResponse(w, r, errCode, err)
		return
	}

	// Check if STS service is initialized
	if h.stsService == nil || !h.stsService.IsInitialized() {
		h.writeSTSErrorResponse(w, r, STSErrSTSNotReady,
			fmt.Errorf("STS service not initialized"))
		return
	}

	// Check if IAM is available for SigV4 verification
	if h.iam == nil {
		h.writeSTSErrorResponse(w, r, STSErrSTSNotReady,
			fmt.Errorf("IAM not configured for STS"))
		return
	}

	// Validate AWS SigV4 authentication
	identity, cred, _, _, sigErrCode := h.iam.verifyV4Signature(r, false)
	if sigErrCode != s3err.ErrNone {
		glog.V(2).Infof("AssumeRole SigV4 verification failed: %v", sigErrCode)
		h.writeSTSErrorResponse(w, r, STSErrAccessDenied,
			fmt.Errorf("invalid AWS signature: %v", sigErrCode))
		return
	}

	if identity == nil {
		h.writeSTSErrorResponse(w, r, STSErrAccessDenied,
			fmt.Errorf("unable to identify caller"))
		return
	}

	// Record the caller so the audit entry for the AssumeRole call itself names
	// who asked for the session, not just the session it minted.
	r = r.WithContext(recordIdentityInContext(r, identity))

	// The session of a user is the user to a trust policy as well. The session
	// of a role is not: the name it was issued to can be one that an identity
	// provider gave.
	var callerSession *sts.SessionInfo
	selfSessionUser := ""
	if token := extractSessionToken(r); token != "" {
		session, err := h.stsService.ValidateSessionToken(r.Context(), token)
		if err != nil {
			// It can expire after its signature was verified.
			glog.V(2).Infof("AssumeRole: session of %s is not valid: %v", identity.Name, err)
			h.writeSTSErrorResponse(w, r, STSErrAccessDenied, fmt.Errorf("invalid session token"))
			return
		}
		callerSession, selfSessionUser = session, utils.ExtractUserNameFromPrincipal(session.RoleArn)
	}
	r = h.withTrustConditions(r, selfSessionUser)
	r = r.WithContext(sts.WithCallerSession(r.Context(), callerSession))
	trustConditions := sts.TrustRequest(r.Context())
	addPrincipalClaims(trustConditions, identity.Claims)
	r = r.WithContext(sts.WithTrustRequest(r.Context(), trustConditions))

	glog.V(2).Infof("AssumeRole: caller identity=%s, roleArn=%s, sessionName=%s",
		identity.Name, roleArn, roleSessionName)

	assumesSelf, callerIsSession, callerSessionPolicy := roleArn == "", false, ""
	// trustedPrincipal is the caller a named role's trust policy admitted;
	// issuance evaluates that trust again on the definition it binds.
	var trustedPrincipal string
	// trustErrCode is what the caller's policies answer for a role that trusts its account.
	trustErrCode := s3err.ErrNone

	// A named role is authorized by its trust policy, which declares which
	// principals may assume it, so no separate identity-side sts:AssumeRole allow
	// is required, unless the trust policy names only the account. An explicit
	// identity-side deny still wins (deny-always-wins).
	// Without a RoleArn the caller assumes a session for itself.
	if roleArn != "" {
		// An ARN that names something other than a role can never resolve to one,
		// and reporting that as "not authorized" sends the caller looking for a
		// permission problem they do not have.
		if utils.ExtractRoleNameFromArn(roleArn) == "" {
			h.writeSTSErrorResponse(w, r, STSErrInvalidParameterValue,
				fmt.Errorf("RoleArn %q is not an IAM role ARN, expected arn:aws:iam::<account>:role/<name>", roleArn))
			return
		}
		callerArn := h.callerPrincipalArn(identity)
		trustedPrincipal = callerArn
		// The trust policy is that of the role in the request, the policies of the
		// caller are asked about roleArn.
		requestedArn := roleArn
		roleArn, err := h.policyARN(r.Context(), requestedArn)
		if err == nil {
			r = r.WithContext(sts.WithAccountTrust(r.Context(), sync.OnceValue(func() bool {
				trustErrCode = h.iam.verifyActionBeyondS3(r, identity, Action(sts.ActionAssumeRole), roleArn)
				return trustErrCode == s3err.ErrNone
			})))
			err = h.iam.ValidateTrustPolicyForPrincipal(r.Context(), requestedArn, callerArn)
		}
		if err != nil {
			glog.V(2).Infof("AssumeRole: %s not authorized to assume %s: %v", identity.Name, requestedArn, err)
			h.writePolicyErrorResponse(w, r, trustErrCode,
				fmt.Errorf("user %s is not authorized to assume role %s", identity.Name, requestedArn))
			return
		}
		errCode := s3err.ErrAccessDenied
		if identity.allowsPermissionBoundary(r, Action(sts.ActionAssumeRole), "", "") {
			errCode = h.iam.explicitDenyByIAM(r, identity, callerArn, sts.ActionAssumeRole, roleArn, false)
		}
		if errCode != s3err.ErrNone {
			glog.V(2).Infof("AssumeRole: identity policy denies %s assuming %s", identity.Name, roleArn)
			h.writePolicyErrorResponse(w, r, errCode,
				fmt.Errorf("user %s is not authorized to assume role %s", identity.Name, roleArn))
			return
		}
	} else {
		// Synthesize the caller ARN when the identity carries none, else the
		// session ends up with an empty role name in its assumed-role ARN.
		roleArn = h.callerPrincipalArn(identity)
		glog.V(2).Infof("AssumeRole: no RoleArn provided, defaulting to caller identity: %s", roleArn)
		if callerSession != nil {
			// The next session would not have this one's session policy.
			if selfSessionUser != "" {
				h.writeSTSErrorResponse(w, r, STSErrAccessDenied, fmt.Errorf("the session of a user cannot assume another one for itself"))
				return
			}
			if callerSession.IsClaimBased() || utils.ExtractRoleNameFromArn(callerSession.RoleArn) == "" {
				h.writeSTSErrorResponse(w, r, STSErrAccessDenied, fmt.Errorf("only the session of a role can assume another one for itself"))
				return
			}
			callerIsSession, callerSessionPolicy = true, callerSession.SessionPolicy
			// The next session is one of the same role: it is bound to the role, and
			// policies that name the role are for it.
			roleArn = callerSession.RoleArn
		}
		policyArn, err := h.policyARN(r.Context(), roleArn)
		errCode := s3err.ErrAccessDenied
		if err == nil && len(identity.permissionBoundary) == 0 {
			errCode = h.iam.VerifyActionPermission(r, identity, Action(sts.ActionAssumeRole), policyArn, "")
		}
		if errCode != s3err.ErrNone {
			glog.Warningf("AssumeRole: caller %s attempted to assume role without RoleArn and lacks sts:AssumeRole permission on %s", identity.Name, roleArn)
			h.writePolicyErrorResponse(w, r, errCode, fmt.Errorf("access denied"))
			return
		}
	}

	sessionPolicyJSON, err := sts.NormalizeSessionPolicy(r.FormValue("Policy"))
	if err != nil {
		h.writeSTSErrorResponse(w, r, STSErrMalformedPolicyDocument,
			fmt.Errorf("invalid Policy document: %w", err))
		return
	}
	if callerSessionPolicy != "" {
		// The renewed session stays as restricted as the one renewing it.
		if sessionPolicyJSON != "" && sessionPolicyJSON != callerSessionPolicy {
			h.writeSTSErrorResponse(w, r, STSErrAccessDenied, fmt.Errorf("a session restricted by a policy cannot renew itself with another one"))
			return
		}
		sessionPolicyJSON = callerSessionPolicy
	}

	// is_admin lets the session bypass base policy evaluation, so it may only
	// travel into a session the caller assumed for itself — a legacy static admin
	// carries no IAM policies for such a session to inherit. Assuming a named role
	// scopes the session to that role's policies, admin caller or not.
	// The session name is the caller's choice, so the session records the
	// caller itself as the user it was issued to; an STS session caller
	// passes on its own user, if it has one.
	sessionUser, parentUser := identity.Name, ""
	if strings.HasPrefix(identity.PrincipalArn, "arn:aws:sts::") {
		sessionUser, parentUser = identity.policyUser()
		if callerSession != nil {
			sessionUser = callerSession.ExternalUserId
		}
	}
	sessionIsAdmin := assumesSelf && identity.isAdmin()
	modifyClaims := func(claims *sts.STSSessionClaims) {
		if callerIsSession {
			claims.WithOriginOf(callerSession)
		} else {
			claims.WithUser(sessionUser, parentUser)
			if callerSession != nil {
				claims.IdentityProvider, claims.ProviderIssuer = callerSession.IdentityProvider, callerSession.ProviderIssuer
				claims.FromLDAP = callerSession.FromLDAP
			}
		}
		if assumesSelf && !callerIsSession {
			// The user's own, not those of a role that has the user's name.
			claims.Policies = h.iam.attachedPolicyNames(identity)
			h.bindToAccessKey(claims, cred)
		}
		if !sessionIsAdmin {
			return
		}
		if claims.RequestContext == nil {
			claims.RequestContext = make(map[string]interface{})
		}
		claims.RequestContext["is_admin"] = true
	}

	// Generate common STS components
	stsCreds, assumedUser, err := h.prepareSTSCredentials(r.Context(), roleArn, trustedPrincipal, roleSessionName, durationSeconds, sessionPolicyJSON, modifyClaims)
	if errors.Is(err, integration.ErrTrustPolicyDenied) {
		// The role was replaced after its trust check by one that does not
		// trust the caller.
		h.writePolicyErrorResponse(w, r, trustErrCode, fmt.Errorf("trust policy denies access"))
		return
	}
	if err != nil {
		h.writeSTSErrorResponse(w, r, STSErrInternalError, err)
		return
	}

	// Build and return response
	xmlResponse := &AssumeRoleResponse{
		Result: AssumeRoleResult{
			Credentials:      stsCreds,
			AssumedRoleUser:  assumedUser,
			PackedPolicySize: computePackedPolicySize(sessionPolicyJSON),
		},
	}
	xmlResponse.ResponseMetadata.RequestId = request_id.GetFromRequest(r)

	s3err.WriteXMLResponse(w, r, http.StatusOK, xmlResponse)
}

// ldapUsernameKey is the condition key with the name that an LDAP provider has for the
// user who logged in.
const ldapUsernameKey = "ldap:username"

// handleAssumeRoleWithLDAPIdentity handles the AssumeRoleWithLDAPIdentity API action
func (h *STSHandlers) handleAssumeRoleWithLDAPIdentity(w http.ResponseWriter, r *http.Request) {
	r = h.withTrustConditions(r, "")

	// Extract parameters from form
	roleArn := r.FormValue("RoleArn")
	roleSessionName := r.FormValue("RoleSessionName")
	ldapUsername := r.FormValue(stsLDAPUsername)
	ldapPassword := r.FormValue(stsLDAPPassword)

	// Validate required parameters
	if roleArn == "" {
		h.writeSTSErrorResponse(w, r, STSErrMissingParameter,
			fmt.Errorf("RoleArn is required"))
		return
	}

	if errCode, err := validateRoleSessionName(roleSessionName); err != nil {
		h.writeSTSErrorResponse(w, r, errCode, err)
		return
	}

	if ldapUsername == "" {
		h.writeSTSErrorResponse(w, r, STSErrMissingParameter,
			fmt.Errorf("LDAPUsername is required"))
		return
	}

	if ldapPassword == "" {
		h.writeSTSErrorResponse(w, r, STSErrMissingParameter,
			fmt.Errorf("LDAPPassword is required"))
		return
	}

	// Parse and validate DurationSeconds using helper
	durationSeconds, errCode, err := h.parseDurationSeconds(r)
	if err != nil {
		h.writeSTSErrorResponse(w, r, errCode, err)
		return
	}

	// Check if STS service is initialized
	if h.stsService == nil || !h.stsService.IsInitialized() {
		h.writeSTSErrorResponse(w, r, STSErrSTSNotReady,
			fmt.Errorf("STS service not initialized"))
		return
	}

	// Optional: specific LDAP provider name
	ldapProviderName := r.FormValue(stsLDAPProviderName)

	// Find an LDAP provider from the registered providers
	var ldapProvider *ldap.LDAPProvider
	ldapProvidersFound := 0
	for _, provider := range h.stsService.GetProviders() {
		// Check if this is an LDAP provider by type assertion
		if p, ok := provider.(*ldap.LDAPProvider); ok {
			if ldapProviderName != "" && p.Name() == ldapProviderName {
				ldapProvider = p
				break
			} else if ldapProviderName == "" && ldapProvider == nil {
				ldapProvider = p
			}
			ldapProvidersFound++
		}
	}

	if ldapProvidersFound > 1 && ldapProviderName == "" {
		glog.Warningf("Multiple LDAP providers found (%d). Using the first one found (non-deterministic). Consider specifying LDAPProviderName.", ldapProvidersFound)
	}

	if ldapProvider == nil {
		glog.V(2).Infof("AssumeRoleWithLDAPIdentity: no LDAP provider configured")
		h.writeSTSErrorResponse(w, r, STSErrSTSNotReady,
			fmt.Errorf("no LDAP provider configured - please add an LDAP provider to IAM configuration"))
		return
	}

	// Authenticate with LDAP provider
	// The provider expects credentials in "username:password" format
	credentials := ldapUsername + ":" + ldapPassword
	identity, err := ldapProvider.Authenticate(r.Context(), credentials)
	if err != nil {
		glog.V(2).Infof("AssumeRoleWithLDAPIdentity: LDAP authentication failed for user %s: %v", ldapUsername, err)
		h.writeSTSErrorResponse(w, r, STSErrAccessDenied,
			fmt.Errorf("authentication failed"))
		return
	}

	glog.V(2).Infof("AssumeRoleWithLDAPIdentity: user %s authenticated successfully, groups=%v",
		ldapUsername, identity.Groups)

	accountID := h.getAccountID()

	ldapUserIdentity := &Identity{
		Name: identity.UserID,
		Account: &Account{
			DisplayName:  identity.DisplayName,
			EmailAddress: identity.Email,
			Id:           identity.UserID,
		},
		PrincipalArn: fmt.Sprintf("arn:aws:iam::%s:user/%s", accountID, identity.UserID),
	}

	// Verify that the identity is allowed to assume the role by checking the Trust Policy
	// The LDAP user doesn't have identity policies, so we strictly check if the Role trusts the provider.
	// A statement for the local user of that name can deny, but not allow.
	trustedPrincipal := ldapUserIdentity.PrincipalArn
	trustConditions := sts.TrustRequest(r.Context())
	trustConditions[policy.FederatedProviderKey] = identity.Provider
	trustConditions[ldapUsernameKey] = identity.UserID
	r = r.WithContext(sts.WithTrustRequest(r.Context(), trustConditions))
	if err := h.iam.ValidateTrustPolicyForPrincipal(r.Context(), roleArn, trustedPrincipal); err != nil {
		glog.V(2).Infof("AssumeRoleWithLDAPIdentity: trust policy validation failed for %s to assume %s: %v", ldapUsername, roleArn, err)
		h.writeSTSErrorResponse(w, r, STSErrAccessDenied, fmt.Errorf("trust policy denies access"))
		return
	}

	sessionPolicyJSON, err := sts.NormalizeSessionPolicy(r.FormValue("Policy"))
	if err != nil {
		h.writeSTSErrorResponse(w, r, STSErrMalformedPolicyDocument,
			fmt.Errorf("invalid Policy document: %w", err))
		return
	}

	// Generate common STS components with LDAP-specific claims
	modifyClaims := func(claims *sts.STSSessionClaims) {
		claims.WithIdentityProvider(sts.ProviderTypeLDAP, identity.UserID, identity.Provider)
		claims.FromLDAP = true
	}

	stsCreds, assumedUser, err := h.prepareSTSCredentials(r.Context(), roleArn, trustedPrincipal, roleSessionName, durationSeconds, sessionPolicyJSON, modifyClaims)
	if errors.Is(err, integration.ErrTrustPolicyDenied) {
		// The role was replaced after its trust check by one that does not
		// trust the caller.
		h.writeSTSErrorResponse(w, r, STSErrAccessDenied, fmt.Errorf("trust policy denies access"))
		return
	}
	if err != nil {
		h.writeSTSErrorResponse(w, r, STSErrInternalError, err)
		return
	}

	// Build and return response
	xmlResponse := &AssumeRoleWithLDAPIdentityResponse{
		Result: LDAPIdentityResult{
			Credentials:      stsCreds,
			AssumedRoleUser:  assumedUser,
			PackedPolicySize: computePackedPolicySize(sessionPolicyJSON),
		},
	}
	xmlResponse.ResponseMetadata.RequestId = request_id.GetFromRequest(r)

	s3err.WriteXMLResponse(w, r, http.StatusOK, xmlResponse)
}

// handleGetFederationToken handles the GetFederationToken API action.
// This allows long-term IAM users to obtain temporary credentials scoped down
// by an optional inline session policy. Temporary credentials cannot call this action.
func (h *STSHandlers) handleGetFederationToken(w http.ResponseWriter, r *http.Request) {
	// Extract parameters
	name := r.FormValue(stsFederationName)

	// Validate required parameters
	if name == "" {
		h.writeSTSErrorResponse(w, r, STSErrMissingParameter,
			fmt.Errorf("Name is required"))
		return
	}

	// AWS requires Name to be 2-32 characters matching [\w+=,.@-]+
	if len(name) < 2 || len(name) > 32 {
		h.writeSTSErrorResponse(w, r, STSErrInvalidParameterValue,
			fmt.Errorf("Name must be between 2 and 32 characters"))
		return
	}
	if !federationNameRegex.MatchString(name) {
		h.writeSTSErrorResponse(w, r, STSErrInvalidParameterValue,
			fmt.Errorf("Name contains invalid characters, must match [\\w+=,.@-]+"))
		return
	}

	// Parse and validate DurationSeconds (up to 36 hours if maxSessionLength allows it)
	maxSec, limit := maxFederationDurationSeconds, h.federationLimit()
	if limitSec := int64(limit / time.Second); limitSec >= minDurationSeconds {
		maxSec = limitSec
	}
	durationSeconds, errCode, err := parseDurationSecondsWithBounds(r, minDurationSeconds, maxSec)
	if err != nil {
		h.writeSTSErrorResponse(w, r, errCode, err)
		return
	}

	// Check if STS service is initialized
	if h.stsService == nil || !h.stsService.IsInitialized() {
		h.writeSTSErrorResponse(w, r, STSErrSTSNotReady,
			fmt.Errorf("STS service not initialized"))
		return
	}

	// Check if IAM is available for SigV4 verification
	if h.iam == nil {
		h.writeSTSErrorResponse(w, r, STSErrSTSNotReady,
			fmt.Errorf("IAM not configured for STS"))
		return
	}

	// Validate AWS SigV4 authentication
	identity, cred, _, _, sigErrCode := h.iam.verifyV4Signature(r, false)
	if sigErrCode != s3err.ErrNone {
		glog.V(2).Infof("GetFederationToken SigV4 verification failed: %v", sigErrCode)
		h.writeSTSErrorResponse(w, r, STSErrAccessDenied,
			fmt.Errorf("invalid AWS signature: %v", sigErrCode))
		return
	}

	if identity == nil {
		h.writeSTSErrorResponse(w, r, STSErrAccessDenied,
			fmt.Errorf("unable to identify caller"))
		return
	}

	// GetFederationToken can only be called by long-term IAM users.
	if extractSessionToken(r) != "" {
		h.writeSTSErrorResponse(w, r, STSErrAccessDenied,
			fmt.Errorf("GetFederationToken cannot be called with temporary credentials"))
		return
	}

	r = r.WithContext(recordIdentityInContext(r, identity))

	glog.V(2).Infof("GetFederationToken: caller identity=%s, name=%s", identity.Name, name)

	accountID := h.getAccountID()

	// Build federated user ARN: arn:aws:sts::<account>:federated-user/<Name>
	federatedUserArn := fmt.Sprintf("arn:aws:sts::%s:federated-user/%s", accountID, name)

	// Check if the caller is authorized to call GetFederationToken for this name.
	// The Admin action answers before the policies, so ask for a Deny as well.
	policyErrCode := s3err.ErrAccessDenied
	if len(identity.permissionBoundary) == 0 {
		policyErrCode = h.iam.verifyActionBeyondS3(r, identity, Action(sts.ActionGetFederationToken), federatedUserArn)
	}
	if policyErrCode == s3err.ErrNone {
		policyErrCode = h.iam.explicitDenyByApplicablePolicies(r, identity, Action(sts.ActionGetFederationToken), federatedUserArn, "")
	}
	if policyErrCode != s3err.ErrNone {
		glog.V(2).Infof("GetFederationToken: caller %s is not authorized to call GetFederationToken", identity.Name)
		h.writePolicyErrorResponse(w, r, policyErrCode,
			fmt.Errorf("user %s is not authorized to call GetFederationToken", identity.Name))
		return
	}

	// Validate session policy if provided
	sessionPolicyJSON, err := sts.NormalizeSessionPolicy(r.FormValue("Policy"))
	if err != nil {
		h.writeSTSErrorResponse(w, r, STSErrMalformedPolicyDocument,
			fmt.Errorf("invalid Policy document: %w", err))
		return
	}

	// Calculate duration (default 12 hours for GetFederationToken)
	duration := time.Duration(defaultFederationDurationSeconds) * time.Second
	if durationSeconds != nil {
		duration = time.Duration(*durationSeconds) * time.Second
	}
	duration = min(duration, limit)

	// Generate session ID
	sessionId, err := sts.GenerateSessionId()
	if err != nil {
		h.writeSTSErrorResponse(w, r, STSErrInternalError,
			fmt.Errorf("failed to generate session ID: %w", err))
		return
	}

	expiration, keyEnd := sessionExpiration(r.Context(), duration)
	federatedUserId := fmt.Sprintf("%s:%s", accountID, name)

	// Create session claims — use the caller's principal ARN as the RoleArn
	// so that policy evaluation resolves the caller's attached policies
	claims := sts.NewSTSSessionClaims(sessionId, h.stsService.Config.Issuer, expiration).
		WithSessionName(name).
		WithRoleInfo(identity.PrincipalArn, federatedUserId, federatedUserArn).
		WithKeyExpiration(keyEnd)
	h.bindToAccessKey(claims, cred)

	// Embed the caller's effective policies into the token.
	// Merge the policies of the SigV4 identity and its groups with those the
	// IAM manager has for the user.
	policySet := make(map[string]struct{})
	for _, p := range h.iam.attachedPolicyNames(identity) {
		policySet[p] = struct{}{}
	}

	var policyManager *integration.IAMManager
	if h.iam.iamIntegration != nil {
		if provider, ok := h.iam.iamIntegration.(IAMManagerProvider); ok {
			policyManager = provider.GetIAMManager()
		}
	}
	if policyManager != nil {
		userPolicies, err := policyManager.GetPoliciesForUser(r.Context(), identity.Name)
		switch {
		case err == nil:
			for _, p := range userPolicies {
				policySet[p] = struct{}{}
			}
		case errors.Is(err, credential.ErrUserNotFound):
			// Legacy-config IAM users authenticated via SigV4 are not
			// present in the IAM user store. Fall back to
			// identity.PolicyNames — the caller's SigV4 identity is
			// authoritative for them.
			glog.V(2).Infof("GetFederationToken: %s not in IAM user store, using SigV4 identity policies only", identity.Name)
		default:
			// Any other failure (store unreachable, misconfigured, etc.)
			// means we cannot compute the caller's effective policies.
			// Fail closed rather than mint a token with an incomplete set.
			glog.V(2).Infof("GetFederationToken: failed to resolve policies for %s: %v", identity.Name, err)
			h.writeSTSErrorResponse(w, r, STSErrInternalError,
				fmt.Errorf("failed to resolve caller policies"))
			return
		}
	}

	if len(policySet) > 0 {
		merged := make([]string, 0, len(policySet))
		for p := range policySet {
			merged = append(merged, p)
		}
		claims.WithPolicies(merged)
	}

	if sessionPolicyJSON != "" {
		claims.WithSessionPolicy(sessionPolicyJSON)
	}

	// Generate JWT session token
	generator := h.stsService.GetTokenGenerator()
	sessionToken, err := generator.GenerateJWTWithClaims(claims)
	if err != nil {
		h.writeSTSErrorResponse(w, r, STSErrInternalError,
			fmt.Errorf("failed to generate session token: %w", err))
		return
	}

	// Generate temporary credentials
	stsCredsDet, err := generator.CredentialGenerator().GenerateTemporaryCredentials(sessionId, expiration)
	if err != nil {
		h.writeSTSErrorResponse(w, r, STSErrInternalError,
			fmt.Errorf("failed to generate temporary credentials: %w", err))
		return
	}

	// Build and return response
	xmlResponse := &GetFederationTokenResponse{
		Result: GetFederationTokenResult{
			Credentials: STSCredentials{
				AccessKeyId:     stsCredsDet.AccessKeyId,
				SecretAccessKey: stsCredsDet.SecretAccessKey,
				SessionToken:    sessionToken,
				Expiration:      expiration.Format(time.RFC3339),
			},
			FederatedUser: FederatedUser{
				FederatedUserId: federatedUserId,
				Arn:             federatedUserArn,
			},
		},
	}
	xmlResponse.ResponseMetadata.RequestId = request_id.GetFromRequest(r)

	s3err.WriteXMLResponse(w, r, http.StatusOK, xmlResponse)
}

// bindToAccessKey makes a session with the caller's own rights end with the key
// that the caller signed the request with.
func (h *STSHandlers) bindToAccessKey(claims *sts.STSSessionClaims, cred *Credential) {
	signingKey, _ := h.iam.stsSigningKeys()
	claims.WithBoundAccessKey(cred.AccessKey, s3_constants.StoredCredentialFingerprint(signingKey, cred.AccessKey, cred.SecretKey))
}

// prepareSTSCredentials extracts common shared logic for credential generation
//
// principalArn is the caller whose assumption of a named role was authorized
// by its trust policy. The role is resolved once, with that trust evaluated
// again on the definition resolved, and the session's role ID, duration cap
// and embedded policies all come from that one definition: a role replaced
// under the same name between the caller's trust check and here yields no
// session rather than one for a role whose trust was never checked.
func (h *STSHandlers) prepareSTSCredentials(ctx context.Context, roleArn, principalArn, roleSessionName string,
	durationSeconds *int64, sessionPolicy string, modifyClaims func(*sts.STSSessionClaims)) (STSCredentials, *AssumedRoleUser, error) {

	duration := time.Hour
	if h.stsService != nil && h.stsService.Config != nil {
		duration = h.stsService.CalculateSessionDuration(durationSeconds)
	} else if durationSeconds != nil {
		duration = time.Duration(*durationSeconds) * time.Second
	}

	// A named role's MaxSessionDuration bounds the resolved duration the same
	// way capDurationByRole does on the SDK paths; self-assumption has no role
	// definition to consult. The role's ID binds the session to this role, so
	// a named role that cannot be resolved here gets no session: one issued
	// without the ID would be bound to no role at all.
	var roleID string
	var resolvedRole *integration.RoleDefinition
	if h.iam != nil && h.iam.iamIntegration != nil {
		if roleName := utils.ExtractRoleNameFromArn(roleArn); roleName != "" {
			if provider, ok := h.iam.iamIntegration.(IAMManagerProvider); ok {
				if mgr := provider.GetIAMManager(); mgr != nil {
					var roleDef *integration.RoleDefinition
					var roleErr error
					if principalArn != "" {
						roleDef, roleErr = mgr.ResolveRoleForPrincipal(ctx, roleArn, principalArn)
					} else {
						roleDef, roleErr = mgr.GetRole(ctx, roleName)
					}
					if roleErr != nil {
						return STSCredentials{}, nil, fmt.Errorf("resolve role %s: %w", roleName, roleErr)
					}
					if roleDef == nil {
						return STSCredentials{}, nil, fmt.Errorf("role %s not found", roleName)
					}
					resolvedRole = roleDef
					roleArn = mgr.RoleARN(roleArn, roleDef)
					roleID = roleDef.RoleId
					if roleDef.MaxSessionDuration > 0 {
						if roleMax := time.Duration(roleDef.MaxSessionDuration) * time.Second; duration > roleMax {
							duration = roleMax
						}
					}
				}
			}
		}
	}

	// Generate session ID
	sessionId, err := sts.GenerateSessionId()
	if err != nil {
		return STSCredentials{}, nil, fmt.Errorf("failed to generate session ID: %w", err)
	}

	expiration, keyEnd := sessionExpiration(ctx, duration)

	// Extract role name from ARN for proper response formatting
	roleName := utils.ExtractRoleNameFromPrincipal(roleArn)
	if roleName == "" {
		// A session that a user assumes for itself
		if userName := utils.ExtractUserNameFromPrincipal(roleArn); userName != "" {
			roleName = sts.UserSessionRoleName(userName)
		}
	}

	if roleName == "" {
		roleName = roleArn // Fallback to full ARN if extraction fails
	}

	accountID := h.getAccountID()

	// Construct AssumedRoleUser ARN - this will be used as the principal for the vended token
	assumedRoleArn := fmt.Sprintf("arn:aws:sts::%s:assumed-role/%s/%s", accountID, roleName, roleSessionName)

	// Use assumedRoleArn as RoleArn in claims if original RoleArn is empty
	// This ensures STSSessionClaims.IsValid() passes (it requires non-empty RoleArn)
	effectiveRoleArn := roleArn
	if effectiveRoleArn == "" {
		effectiveRoleArn = assumedRoleArn
	}

	// Create session claims with role information
	// SECURITY: Use the assumedRoleArn as the principal in the token.
	// This ensures that subsequent requests using this token are correctly identified as the assumed role.
	claims := sts.NewSTSSessionClaims(sessionId, h.stsService.Config.Issuer, expiration).
		WithSessionName(roleSessionName).
		WithRoleInfo(effectiveRoleArn, fmt.Sprintf("%s:%s", roleName, roleSessionName), assumedRoleArn).
		WithRoleId(roleID).
		WithKeyExpiration(keyEnd)

	// The names of the role's attached policies are for gateways of earlier versions. This
	// one reads them from the role for each request.
	var policyManager *integration.IAMManager
	if h.iam != nil && h.iam.iamIntegration != nil {
		if provider, ok := h.iam.iamIntegration.(IAMManagerProvider); ok {
			policyManager = provider.GetIAMManager()
		}
	}

	if policyManager != nil {
		roleNameForPolicies := utils.ExtractRoleNameFromArn(roleArn)
		if roleNameForPolicies == "" {
			roleNameForPolicies = utils.ExtractRoleNameFromPrincipal(roleArn)
		}

		if roleNameForPolicies != "" && len(claims.Policies) == 0 {
			roleDef, err := resolvedRole, error(nil)
			if roleDef == nil || roleDef.RoleName != roleNameForPolicies {
				roleDef, err = policyManager.GetRole(ctx, roleNameForPolicies)
			}
			if err != nil {
				glog.V(2).Infof("Failed to load role %q for policy embedding: %v", roleNameForPolicies, err)
			} else if roleDef == nil {
				glog.V(2).Infof("Role definition %q was missing for policy embedding", roleNameForPolicies)
			} else if len(roleDef.AttachedPolicies) > 0 {
				claims.WithPolicies(roleDef.AttachedPolicies)
			}
		}
	}

	if sessionPolicy != "" {
		claims.WithSessionPolicy(sessionPolicy)
	}

	// Apply custom claims if provided (e.g., LDAP identity)
	if modifyClaims != nil {
		modifyClaims(claims)
	}

	// Generate JWT session token
	generator := h.stsService.GetTokenGenerator()
	sessionToken, err := generator.GenerateJWTWithClaims(claims)
	if err != nil {
		return STSCredentials{}, nil, fmt.Errorf("failed to generate session token: %w", err)
	}

	// Generate temporary credentials (deterministic based on sessionId)
	stsCredsDet, err := generator.CredentialGenerator().GenerateTemporaryCredentials(sessionId, expiration)
	if err != nil {
		return STSCredentials{}, nil, fmt.Errorf("failed to generate temporary credentials: %w", err)
	}
	accessKeyId := stsCredsDet.AccessKeyId
	secretAccessKey := stsCredsDet.SecretAccessKey

	stsCreds := STSCredentials{
		AccessKeyId:     accessKeyId,
		SecretAccessKey: secretAccessKey,
		SessionToken:    sessionToken,
		Expiration:      expiration.Format(time.RFC3339),
	}

	assumedUser := &AssumedRoleUser{
		AssumedRoleId: fmt.Sprintf("%s:%s", roleName, roleSessionName),
		Arn:           assumedRoleArn,
	}

	return stsCreds, assumedUser, nil
}

// handleGetCallerIdentity handles the GetCallerIdentity API action.
// It returns the identity (ARN, account, user ID) of the caller based on SigV4 authentication.
func (h *STSHandlers) handleGetCallerIdentity(w http.ResponseWriter, r *http.Request) {
	if h.iam == nil {
		h.writeSTSErrorResponse(w, r, STSErrSTSNotReady,
			fmt.Errorf("IAM not configured for STS"))
		return
	}

	identity, _, _, _, sigErrCode := h.iam.verifyV4Signature(r, false)
	if sigErrCode != s3err.ErrNone {
		glog.V(2).Infof("GetCallerIdentity SigV4 verification failed: %v", sigErrCode)
		h.writeSTSErrorResponse(w, r, STSErrAccessDenied,
			fmt.Errorf("invalid AWS signature: %v", sigErrCode))
		return
	}

	if identity == nil {
		h.writeSTSErrorResponse(w, r, STSErrAccessDenied,
			fmt.Errorf("unable to identify caller"))
		return
	}

	accountID := h.getAccountID()
	arn := h.callerPrincipalArn(identity)
	userId := identity.Name

	r = r.WithContext(recordIdentityInContext(r, identity))

	glog.V(2).Infof("GetCallerIdentity: identity=%s, arn=%s, account=%s", identity.Name, arn, accountID)

	xmlResponse := &GetCallerIdentityResponse{
		Result: GetCallerIdentityResult{
			Arn:     arn,
			UserId:  userId,
			Account: accountID,
		},
	}
	xmlResponse.ResponseMetadata.RequestId = request_id.GetFromRequest(r)

	s3err.WriteXMLResponse(w, r, http.StatusOK, xmlResponse)
}

// STS Response types for XML marshaling

// AssumeRoleWithWebIdentityResponse is the response for AssumeRoleWithWebIdentity
type AssumeRoleWithWebIdentityResponse struct {
	XMLName          xml.Name          `xml:"https://sts.amazonaws.com/doc/2011-06-15/ AssumeRoleWithWebIdentityResponse"`
	Result           WebIdentityResult `xml:"AssumeRoleWithWebIdentityResult"`
	ResponseMetadata struct {
		RequestId string `xml:"RequestId,omitempty"`
	} `xml:"ResponseMetadata,omitempty"`
}

// WebIdentityResult contains the result of AssumeRoleWithWebIdentity
type WebIdentityResult struct {
	Credentials                 STSCredentials   `xml:"Credentials"`
	SubjectFromWebIdentityToken string           `xml:"SubjectFromWebIdentityToken,omitempty"`
	AssumedRoleUser             *AssumedRoleUser `xml:"AssumedRoleUser,omitempty"`
	PackedPolicySize            *int64           `xml:"PackedPolicySize,omitempty"`
}

// STSCredentials represents temporary security credentials
type STSCredentials struct {
	AccessKeyId     string `xml:"AccessKeyId"`
	SecretAccessKey string `xml:"SecretAccessKey"`
	SessionToken    string `xml:"SessionToken"`
	Expiration      string `xml:"Expiration"`
}

// AssumedRoleUser contains information about the assumed role
type AssumedRoleUser struct {
	AssumedRoleId string `xml:"AssumedRoleId"`
	Arn           string `xml:"Arn"`
}

// AssumeRoleResponse is the response for AssumeRole
type AssumeRoleResponse struct {
	XMLName          xml.Name         `xml:"https://sts.amazonaws.com/doc/2011-06-15/ AssumeRoleResponse"`
	Result           AssumeRoleResult `xml:"AssumeRoleResult"`
	ResponseMetadata struct {
		RequestId string `xml:"RequestId,omitempty"`
	} `xml:"ResponseMetadata,omitempty"`
}

// AssumeRoleResult contains the result of AssumeRole
type AssumeRoleResult struct {
	Credentials      STSCredentials   `xml:"Credentials"`
	AssumedRoleUser  *AssumedRoleUser `xml:"AssumedRoleUser,omitempty"`
	PackedPolicySize *int64           `xml:"PackedPolicySize,omitempty"`
}

// AssumeRoleWithLDAPIdentityResponse is the response for AssumeRoleWithLDAPIdentity
type AssumeRoleWithLDAPIdentityResponse struct {
	XMLName          xml.Name           `xml:"https://sts.amazonaws.com/doc/2011-06-15/ AssumeRoleWithLDAPIdentityResponse"`
	Result           LDAPIdentityResult `xml:"AssumeRoleWithLDAPIdentityResult"`
	ResponseMetadata struct {
		RequestId string `xml:"RequestId,omitempty"`
	} `xml:"ResponseMetadata,omitempty"`
}

// LDAPIdentityResult contains the result of AssumeRoleWithLDAPIdentity
type LDAPIdentityResult struct {
	Credentials      STSCredentials   `xml:"Credentials"`
	AssumedRoleUser  *AssumedRoleUser `xml:"AssumedRoleUser,omitempty"`
	PackedPolicySize *int64           `xml:"PackedPolicySize,omitempty"`
}

// GetCallerIdentityResponse is the response for GetCallerIdentity
type GetCallerIdentityResponse struct {
	XMLName          xml.Name                `xml:"https://sts.amazonaws.com/doc/2011-06-15/ GetCallerIdentityResponse"`
	Result           GetCallerIdentityResult `xml:"GetCallerIdentityResult"`
	ResponseMetadata struct {
		RequestId string `xml:"RequestId,omitempty"`
	} `xml:"ResponseMetadata,omitempty"`
}

// GetCallerIdentityResult contains the result of GetCallerIdentity
type GetCallerIdentityResult struct {
	Arn     string `xml:"Arn"`
	UserId  string `xml:"UserId"`
	Account string `xml:"Account"`
}

// GetFederationTokenResponse is the response for GetFederationToken
type GetFederationTokenResponse struct {
	XMLName          xml.Name                 `xml:"https://sts.amazonaws.com/doc/2011-06-15/ GetFederationTokenResponse"`
	Result           GetFederationTokenResult `xml:"GetFederationTokenResult"`
	ResponseMetadata struct {
		RequestId string `xml:"RequestId,omitempty"`
	} `xml:"ResponseMetadata,omitempty"`
}

// GetFederationTokenResult contains the result of GetFederationToken
type GetFederationTokenResult struct {
	Credentials   STSCredentials `xml:"Credentials"`
	FederatedUser FederatedUser  `xml:"FederatedUser"`
}

// FederatedUser contains information about the federated user
type FederatedUser struct {
	FederatedUserId string `xml:"FederatedUserId"`
	Arn             string `xml:"Arn"`
}

// STS Error types

// STSErrorCode represents STS error codes
type STSErrorCode string

const (
	STSErrAccessDenied            STSErrorCode = "AccessDenied"
	STSErrExpiredToken            STSErrorCode = "ExpiredTokenException"
	STSErrInvalidAction           STSErrorCode = "InvalidAction"
	STSErrInvalidParameterValue   STSErrorCode = "InvalidParameterValue"
	STSErrMalformedPolicyDocument STSErrorCode = "MalformedPolicyDocument"
	STSErrMissingParameter        STSErrorCode = "MissingParameter"
	STSErrSTSNotReady             STSErrorCode = "ServiceUnavailable"
	STSErrInternalError           STSErrorCode = "InternalError"
)

// stsErrorResponses maps error codes to HTTP status and messages
var stsErrorResponses = map[STSErrorCode]struct {
	HTTPStatusCode int
	Message        string
}{
	STSErrAccessDenied:            {http.StatusForbidden, "Access Denied"},
	STSErrExpiredToken:            {http.StatusBadRequest, "Token has expired"},
	STSErrInvalidAction:           {http.StatusBadRequest, "Invalid action"},
	STSErrInvalidParameterValue:   {http.StatusBadRequest, "Invalid parameter value"},
	STSErrMalformedPolicyDocument: {http.StatusBadRequest, "Malformed policy document"},
	STSErrMissingParameter:        {http.StatusBadRequest, "Missing required parameter"},
	STSErrSTSNotReady:             {http.StatusServiceUnavailable, "STS service not ready"},
	STSErrInternalError:           {http.StatusInternalServerError, "Internal error"},
}

// STSErrorResponse is the XML error response format
type STSErrorResponse struct {
	XMLName xml.Name `xml:"https://sts.amazonaws.com/doc/2011-06-15/ ErrorResponse"`
	Error   struct {
		Type    string `xml:"Type"`
		Code    string `xml:"Code"`
		Message string `xml:"Message"`
	} `xml:"Error"`
	RequestId string `xml:"RequestId"`
}

// writePolicyErrorResponse answers a request that the policies of its caller do not
// allow with denied, or with an internal error if one of them could not be loaded.
func (h *STSHandlers) writePolicyErrorResponse(w http.ResponseWriter, r *http.Request, errCode s3err.ErrorCode, denied error) {
	if errCode == s3err.ErrInternalError {
		h.writeSTSErrorResponse(w, r, STSErrInternalError, errors.New("the policies of the caller cannot be loaded"))
		return
	}
	h.writeSTSErrorResponse(w, r, STSErrAccessDenied, denied)
}

// writeSTSErrorResponse writes an STS error response
func (h *STSHandlers) writeSTSErrorResponse(w http.ResponseWriter, r *http.Request, code STSErrorCode, err error) {
	errInfo, ok := stsErrorResponses[code]
	if !ok {
		errInfo = stsErrorResponses[STSErrInternalError]
	}

	message := errInfo.Message
	if err != nil {
		message = s3err.ErrorText(err.Error())
	}

	response := STSErrorResponse{
		RequestId: request_id.GetFromRequest(r),
	}

	// Server-side errors use "Receiver" type per AWS spec
	if code == STSErrInternalError || code == STSErrSTSNotReady {
		response.Error.Type = "Receiver"
	} else {
		response.Error.Type = "Sender"
	}

	response.Error.Code = string(code)
	response.Error.Message = message

	glog.V(1).Infof("STS error response: code=%s, type=%s, message=%s", code, response.Error.Type, message)
	s3err.WriteXMLResponse(w, r, errInfo.HTTPStatusCode, response)
}
