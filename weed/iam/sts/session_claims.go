package sts

import (
	"crypto/sha256"
	"encoding/base64"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/utils"
)

// UserSessionRoleName is what the session that a user assumes for itself has in its
// principal where others have the name of their role. No role can have such a name.
func UserSessionRoleName(userName string) string {
	return "user~" + userName
}

// ComputeParentUser returns a stable per-identity hash derived from the OIDC
// (sub, iss) tuple. Only the (sub, iss) pair is guaranteed stable across token
// refreshes per OpenID Connect Core 1.0 §5.7, so any per-user state (audit
// logs, quotas) must key off this value rather than the access-key or session
// id. The hash is base64-rawurl-encoded SHA-256 over "openid:<sub>:<iss>" so
// it stays filesystem-safe and bounded in length for storage in audit paths.
func ComputeParentUser(sub, iss string) string {
	if sub == "" || iss == "" {
		return ""
	}
	h := sha256.Sum256([]byte("openid:" + sub + ":" + iss))
	return base64.RawURLEncoding.EncodeToString(h[:])
}

// IsParentUserID reports whether s has the shape ComputeParentUser produces —
// a base64url-encoded SHA-256 — i.e. an already issuer-scoped id rather than a
// bare subject string.
func IsParentUserID(s string) bool {
	b, err := base64.RawURLEncoding.DecodeString(s)
	return err == nil && len(b) == sha256.Size
}

// identityClaimPriority is the order in which ResolveIdentityClaim looks for a
// human-readable, authoritative identity attribute in an STS request context.
// The context is populated at federation time from the validated OIDC token
// (see AssumeRoleWithWebIdentity), so every entry here is server-asserted and
// not client-supplied. preferred_username/email/name are conventional OIDC
// user claims; sub is the always-present stable subject identifier and the
// final fallback so a federated session never audits as fully anonymous.
var identityClaimPriority = []string{"preferred_username", "email", "name", "sub"}

// ResolveIdentityClaim returns the most human-readable authoritative identity
// claim available in ctx, or "" when none is present. ctx is the STS request
// context (sessionInfo.RequestContext) populated from the validated OIDC token
// at federation time. Non-string values are skipped so a structured claim
// never leaks into an audit-facing field. Whitespace-only values are treated
// as absent so a blank preferred claim does not mask a usable email or sub.
func ResolveIdentityClaim(ctx map[string]interface{}) string {
	if len(ctx) == 0 {
		return ""
	}
	for _, key := range identityClaimPriority {
		if v, ok := ctx[key].(string); ok {
			if trimmed := strings.TrimSpace(v); trimmed != "" {
				return trimmed
			}
		}
	}
	return ""
}

// STSSessionClaims represents comprehensive session information embedded in JWT tokens
// This eliminates the need for separate session storage by embedding all session
// metadata directly in the token itself - enabling true stateless operation
type STSSessionClaims struct {
	jwt.RegisteredClaims

	// Session identification
	SessionId   string `json:"sid"`  // session_id (abbreviated for smaller tokens)
	SessionName string `json:"snam"` // session_name (abbreviated for smaller tokens)
	TokenType   string `json:"typ"`  // token_type

	// Role information
	RoleArn     string `json:"role"`          // role_arn
	RoleId      string `json:"rid,omitempty"` // unique ID of the assumed role
	AssumedRole string `json:"assumed"`       // assumed_role_user
	Principal   string `json:"principal"`     // principal_arn

	// Authorization data
	Policies []string `json:"pol,omitempty"` // policies (abbreviated)
	// SessionPolicy contains inline session policy JSON (optional)
	SessionPolicy string `json:"spol,omitempty"`

	// Identity provider information
	IdentityProvider string `json:"idp"`      // identity_provider
	ExternalUserId   string `json:"ext_uid"`  // external_user_id
	ProviderIssuer   string `json:"prov_iss"` // provider_issuer
	// FromLDAP is set for a user of an LDAP provider. The name of a provider does not
	// tell its kind.
	FromLDAP bool `json:"ldap,omitempty"`

	// Request context (optional, for policy evaluation)
	RequestContext map[string]interface{} `json:"req_ctx,omitempty"`
	// issuedContext is the req_ctx of a validated token, for the next session of
	// its user.
	issuedContext map[string]interface{}

	// Session metadata
	AssumedAt   time.Time `json:"assumed_at"`        // when role was assumed
	MaxDuration int64     `json:"max_dur,omitempty"` // maximum session duration in seconds

	// KeyExpiresAt is when the access key ends that the first of a chain of
	// sessions was requested with, if it does. No session of the chain is longer.
	KeyExpiresAt *jwt.NumericDate `json:"key_exp,omitempty"`

	// ParentUser is a stable hash of (sub, iss) for tokens minted from an OIDC
	// identity. It survives token rotation since only the (sub, iss) tuple is
	// guaranteed stable per OpenID Connect Core 1.0. Empty for non-federated
	// session types.
	ParentUser string `json:"puid,omitempty"`

	// SourceAccessKeyId is the access key the caller authenticated with when
	// a SeaweedFS service minted the session for it (AssumeRoleForPrincipal);
	// empty for every other session type.
	SourceAccessKeyId string `json:"src_ak,omitempty"`

	// BoundAccessKeyId is the stored credential the session is bound to: the
	// session ends when that key is gone. It is a claim of its own because
	// tokens minted before the binding existed carry SourceAccessKeyId as an
	// audit field, never a binding — enforcing those would break them.
	BoundAccessKeyId          string `json:"bind_ak,omitempty"`
	BoundAccessKeyFingerprint string `json:"bind_fp,omitempty"`

	// BoundResource is what the session was issued for, as the minting service
	// writes it. The session ends with it.
	BoundResource string `json:"bind_res,omitempty"`

	// BoundIdentity is the identity the session was issued for if its request had no
	// key to bind to, and BoundCertificate the entry that its client certificate
	// matched. The session ends with them.
	BoundIdentity    string `json:"bind_id,omitempty"`
	BoundCertificate string `json:"bind_cert,omitempty"`
}

// NewSTSSessionClaims creates new STS session claims with all required information
func NewSTSSessionClaims(sessionId, issuer string, expiresAt time.Time) *STSSessionClaims {
	now := time.Now()
	return &STSSessionClaims{
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    issuer,
			Subject:   sessionId,
			IssuedAt:  jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(expiresAt),
			NotBefore: jwt.NewNumericDate(now),
			// jti = sessionId. The session id is already a unique random
			// identifier, so reusing it as the JWT id avoids a second secret
			// while still giving the revocation layer a stable lookup key.
			ID: sessionId,
		},
		SessionId: sessionId,
		TokenType: TokenTypeSession,
		AssumedAt: now,
	}
}

// ToSessionInfo converts JWT claims back to SessionInfo structure
// This enables seamless integration with existing code expecting SessionInfo
func (c *STSSessionClaims) ToSessionInfo(credGen *CredentialGenerator) *SessionInfo {
	var expiresAt time.Time
	if c.ExpiresAt != nil {
		expiresAt = c.ExpiresAt.Time
	}
	var keyExpiresAt time.Time
	if c.KeyExpiresAt != nil {
		keyExpiresAt = c.KeyExpiresAt.Time
	}

	var credentials *Credentials
	if credGen != nil {
		creds, err := credGen.GenerateTemporaryCredentials(c.SessionId, expiresAt)
		if err != nil {
			glog.Warningf("Failed to generate credentials for STS session %s: %v", c.SessionId, err)
		} else {
			credentials = creds
		}
	}

	principal := c.Principal
	if user := utils.ExtractUserNameFromPrincipal(c.RoleArn); user != "" {
		// Earlier versions wrote the name of the user as if it was that of a role.
		principal = strings.Replace(principal, ":assumed-role/"+user+"/", ":assumed-role/"+UserSessionRoleName(user)+"/", 1)
	}

	return &SessionInfo{
		SessionId:        c.SessionId,
		SessionName:      c.SessionName,
		RoleArn:          c.RoleArn,
		RoleId:           c.RoleId,
		AssumedRoleUser:  c.AssumedRole,
		Principal:        principal,
		Policies:         c.Policies,
		SessionPolicy:    c.SessionPolicy,
		ExpiresAt:        expiresAt,
		IdentityProvider: c.IdentityProvider,
		ExternalUserId:   c.ExternalUserId,
		ProviderIssuer:   c.ProviderIssuer,
		FromLDAP:         c.FromLDAP,
		RequestContext:   c.RequestContext,
		IssuedContext:    c.issuedContext,
		ParentUser:       c.ParentUser,
		KeyExpiresAt:     keyExpiresAt,
		// The access key the session was minted for, if recorded
		SourceAccessKeyId: c.SourceAccessKeyId,
		// The stored credential the session is bound to, if any
		BoundAccessKeyId:          c.BoundAccessKeyId,
		BoundAccessKeyFingerprint: c.BoundAccessKeyFingerprint,
		BoundResource:             c.BoundResource,
		BoundIdentity:             c.BoundIdentity,
		BoundCertificate:          c.BoundCertificate,
		// Provide the Subject (sub) from registered claims
		Subject:     c.Subject,
		Credentials: credentials,
	}
}

// clone returns a copy that the caller may change.
func (c *STSSessionClaims) clone() *STSSessionClaims {
	copied := *c
	copied.Audience = slices.Clone(c.Audience)
	copied.Policies = slices.Clone(c.Policies)
	copied.RequestContext, _ = policy.CloneValue(c.RequestContext).(map[string]interface{})
	copied.issuedContext, _ = policy.CloneValue(c.issuedContext).(map[string]interface{})
	for _, date := range []**jwt.NumericDate{&copied.ExpiresAt, &copied.NotBefore, &copied.IssuedAt, &copied.KeyExpiresAt} {
		if *date != nil {
			*date = &jwt.NumericDate{Time: (*date).Time}
		}
	}
	return &copied
}

// IsValid checks if the session claims are valid (not expired, etc.)
func (c *STSSessionClaims) IsValid() bool {
	now := time.Now()

	// Check expiration
	if c.ExpiresAt != nil && c.ExpiresAt.Before(now) {
		return false
	}

	// Check not-before
	if c.NotBefore != nil && c.NotBefore.After(now) {
		return false
	}

	// Ensure required fields are present
	if c.SessionId == "" || c.RoleArn == "" || c.Principal == "" {
		return false
	}

	return true
}

// GetSessionId returns the session identifier
func (c *STSSessionClaims) GetSessionId() string {
	return c.SessionId
}

// GetExpiresAt returns the expiration time
func (c *STSSessionClaims) GetExpiresAt() time.Time {
	if c.ExpiresAt != nil {
		return c.ExpiresAt.Time
	}
	return time.Time{}
}

// WithRoleInfo sets role-related information in the claims
func (c *STSSessionClaims) WithRoleInfo(roleArn, assumedRole, principal string) *STSSessionClaims {
	c.RoleArn = roleArn
	c.AssumedRole = assumedRole
	c.Principal = principal
	return c
}

// WithPolicies sets the policies associated with this session
// WithRoleId binds the session to the assumed role's unique ID. An empty ID
// leaves the session unbound (roles that predate role IDs).
func (c *STSSessionClaims) WithRoleId(roleId string) *STSSessionClaims {
	c.RoleId = roleId
	return c
}

func (c *STSSessionClaims) WithPolicies(policies []string) *STSSessionClaims {
	c.Policies = policies
	return c
}

// WithSessionPolicy sets the inline session policy JSON for this session
func (c *STSSessionClaims) WithSessionPolicy(policy string) *STSSessionClaims {
	c.SessionPolicy = policy
	return c
}

// WithIdentityProvider sets identity provider information
func (c *STSSessionClaims) WithIdentityProvider(providerName, externalUserId, providerIssuer string) *STSSessionClaims {
	c.IdentityProvider = providerName
	c.ExternalUserId = externalUserId
	c.ProviderIssuer = providerIssuer
	return c
}

// WithRequestContext sets request context for policy evaluation
func (c *STSSessionClaims) WithRequestContext(ctx map[string]interface{}) *STSSessionClaims {
	c.RequestContext = ctx
	return c
}

// WithOriginOf makes this the session of whoever the other one was issued to, in
// the same role, and lets it end with the same access key.
func (c *STSSessionClaims) WithOriginOf(session *SessionInfo) *STSSessionClaims {
	if session.RoleId != "" {
		c.RoleId = session.RoleId
	}
	c.FromLDAP = session.FromLDAP
	return c.WithIdentityProvider(session.IdentityProvider, session.ExternalUserId, session.ProviderIssuer).
		WithParentUser(session.ParentUser).
		WithRequestContext(maps.Clone(session.IssuedContext)).
		WithSourceAccessKeyId(session.SourceAccessKeyId).
		WithBoundAccessKey(session.BoundAccessKeyId, session.BoundAccessKeyFingerprint).
		WithBoundResource(session.BoundResource).
		WithBoundIdentity(session.BoundIdentity, session.BoundCertificate)
}

// WithBoundResource binds the session to what it is issued for.
func (c *STSSessionClaims) WithBoundResource(resource string) *STSSessionClaims {
	c.BoundResource = resource
	return c
}

// WithBoundIdentity binds the session to an identity that has no key in the request,
// and to the entry that its client certificate matched, if it has one.
func (c *STSSessionClaims) WithBoundIdentity(name, certificate string) *STSSessionClaims {
	c.BoundIdentity, c.BoundCertificate = name, certificate
	return c
}

// WithUser makes this a session of the user that another session or an OIDC token belongs
// to. parentUser is empty if that is not an OIDC user, whose name is its subject.
func (c *STSSessionClaims) WithUser(name, parentUser string) *STSSessionClaims {
	c.ExternalUserId = name
	if parentUser == "" {
		return c
	}
	return c.WithParentUser(parentUser).WithRequestContext(map[string]interface{}{"sub": name})
}

// WithMaxDuration sets the maximum session duration
func (c *STSSessionClaims) WithMaxDuration(duration time.Duration) *STSSessionClaims {
	c.MaxDuration = int64(duration.Seconds())
	return c
}

// WithKeyExpiration records the end of the access key that the session goes back to.
func (c *STSSessionClaims) WithKeyExpiration(end time.Time) *STSSessionClaims {
	if !end.IsZero() {
		c.KeyExpiresAt = jwt.NewNumericDate(end)
	}
	return c
}

// WithSessionName sets the session name
func (c *STSSessionClaims) WithSessionName(sessionName string) *STSSessionClaims {
	c.SessionName = sessionName
	return c
}

// WithSourceAccessKeyId records the access key the session was minted for.
func (c *STSSessionClaims) WithSourceAccessKeyId(accessKeyId string) *STSSessionClaims {
	c.SourceAccessKeyId = accessKeyId
	return c
}

// WithBoundAccessKey binds the session to a stored credential: the key id it
// was vended for and a fingerprint of its secret at mint time.
func (c *STSSessionClaims) WithBoundAccessKey(accessKeyId, fingerprint string) *STSSessionClaims {
	c.BoundAccessKeyId = accessKeyId
	c.BoundAccessKeyFingerprint = fingerprint
	return c
}

// WithParentUser sets the stable per-identity hash for the session. See
// ComputeParentUser for the derivation rule.
func (c *STSSessionClaims) WithParentUser(parentUser string) *STSSessionClaims {
	c.ParentUser = parentUser
	return c
}
