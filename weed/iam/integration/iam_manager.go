package integration

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/iam"
	"github.com/seaweedfs/seaweedfs/weed/iam/oidc"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/providers"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/iam/utils"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/security"
)

// maxPoliciesForEvaluation defines an upper bound on the number of policies that
// will be evaluated for a single request. This protects against pathological or
// malicious inputs that attempt to create extremely large policy lists.
const maxPoliciesForEvaluation = 1024

// IAMManager orchestrates all IAM components
type IAMManager struct {
	stsService        *sts.STSService
	policyEngine      *policy.PolicyEngine
	roleStore         RoleStore
	userStore         UserStore
	oidcProviderStore OIDCProviderStore
	// staticOIDCProviders are the OIDC providers of this server's IAM config
	// file, by ARN. No store holds them (see installOIDCProviderStore).
	staticOIDCProviders map[string]*OIDCProviderRecord
	// staticRoles are the roles of this server's IAM config file, by name, once
	// LoadStaticRoles has run (see installRoleStore).
	staticRoles map[string]*RoleDefinition
	// staticPolicies are the policies of this server's IAM config file, by name
	staticPolicies map[string]*iam_pb.Policy
	// unstoredPolicies are the same while the policy store does not have them.
	unstoredPolicies atomic.Pointer[map[string]*policy.PolicyDocument]
	// oidcRetryMu guards the background refresh retry and which store is
	// current: cancelOIDCLoad stops the retry, oidcRetryGen names the one
	// running (0 when none) so at most one runs, and oidcRetryAgain records a
	// refresh that failed while it ran, so the retry runs once more.
	oidcRetryMu    sync.Mutex
	cancelOIDCLoad context.CancelFunc
	oidcRetryGen   uint64
	oidcRetrySeq   uint64
	oidcRetryAgain bool
	// oidcRefreshMu serializes refreshes from reading the store to handing
	// STS the result, so an older snapshot cannot replace a newer one.
	// oidcManagedProviders caches the provider built per stored record so a
	// refresh reuses unchanged providers and keeps their JWKS cache.
	oidcRefreshMu        sync.Mutex
	oidcManagedProviders map[string]*oidcManagedProvider
	oidcAuditSink        OIDCProviderAuditSink
	revocationStore      SessionRevocationStore
	filerAddressProvider func() string // Function to get current filer address
	filerDialOption                    // set before Initialize, which passes it to the stores
	initialized          bool
}

// SetOIDCProviderAuditSink configures the lifecycle event sink. When nil
// (default), GlogAuditSink is used so events still surface in logs.
func (m *IAMManager) SetOIDCProviderAuditSink(sink OIDCProviderAuditSink) {
	passGrpcDialOption(sink, m.grpcDialOption)
	m.oidcAuditSink = sink
}

// emitOIDCAudit logs a lifecycle event. Errors are swallowed: an audit
// failure must never block an IAM mutation that has already succeeded.
func (m *IAMManager) emitOIDCAudit(ctx context.Context, eventType OIDCProviderAuditEventType, arn, url string, detail map[string]string) {
	sink := m.oidcAuditSink
	if sink == nil {
		sink = GlogAuditSink{}
	}
	event := &OIDCProviderAuditEvent{
		Type:       eventType,
		ARN:        arn,
		URL:        url,
		Detail:     detail,
		OccurredAt: time.Now().UTC(),
	}
	if err := sink.Emit(ctx, event); err != nil {
		glog.Warningf("OIDC audit emit %s for %s: %v", eventType, arn, err)
	}
}

// SetSessionRevocationStore configures the per-session revocation list. When
// nil, RevokeSession returns an error and IsSessionRevoked is a no-op (every
// session is considered live until natural expiry). Operators who want
// revocation must wire a store explicitly.
func (m *IAMManager) SetSessionRevocationStore(store SessionRevocationStore) {
	passGrpcDialOption(store, m.grpcDialOption)
	m.revocationStore = store
}

// RevokeSession marks a session as revoked using its JTI (which equals the
// session ID for STS-issued tokens).
func (m *IAMManager) RevokeSession(ctx context.Context, jti string, expiresAt time.Time, reason string) error {
	if m.revocationStore == nil {
		return fmt.Errorf("session revocation store not configured")
	}
	if jti == "" {
		return fmt.Errorf("jti cannot be empty")
	}
	return m.revocationStore.Revoke(ctx, m.getFilerAddress(), &RevocationEntry{
		JTI:       jti,
		ExpiresAt: expiresAt,
		Reason:    reason,
	})
}

// IsSessionRevoked returns true if the given JTI has been revoked. Returns
// false (with nil error) when no revocation store is configured.
func (m *IAMManager) IsSessionRevoked(ctx context.Context, jti string) (bool, error) {
	if m.revocationStore == nil || jti == "" {
		return false, nil
	}
	return m.revocationStore.IsRevoked(ctx, m.getFilerAddress(), jti)
}

// PurgeRevokedSessions removes revocation entries whose underlying session
// has already expired. Safe to call on a cron schedule.
func (m *IAMManager) PurgeRevokedSessions(ctx context.Context) (int, error) {
	if m.revocationStore == nil {
		return 0, nil
	}
	return m.revocationStore.Purge(ctx, m.getFilerAddress(), time.Now().UTC())
}

// SetOIDCProviderStore configures the IAM-managed OIDC provider store. When
// nil, OIDC provider IAM actions return ServiceNotReady.
func (m *IAMManager) SetOIDCProviderStore(store OIDCProviderStore) {
	m.installOIDCProviderStore(store)
}

// GetOIDCProviderStore returns the configured store (may be nil).
func (m *IAMManager) GetOIDCProviderStore() OIDCProviderStore {
	return m.oidcProviderStore
}

// GetRoleStore returns the configured role store.
func (m *IAMManager) GetRoleStore() RoleStore {
	return m.roleStore
}

// SetRoleStore replaces the role store. An S3 server builds the list of
// directories it watches for peers' changes once, at startup, from the store
// installed then (RoleStoreDirectory): a filer-backed store installed later
// with a different basePath is not watched, so peers' changes to it reach this
// server's cached roles only when the cache expires.
func (m *IAMManager) SetRoleStore(store RoleStore) {
	m.installRoleStore(context.Background(), store)
}

// GetOIDCProvider returns the record for the given ARN, or an error if the
// store is not configured or the record is missing.
func (m *IAMManager) GetOIDCProvider(ctx context.Context, arn string) (*OIDCProviderRecord, error) {
	if m.oidcProviderStore == nil {
		return nil, fmt.Errorf("OIDC provider store not configured")
	}
	rec, err := m.oidcProviderStore.GetProviderByARN(ctx, m.getFilerAddress(), arn)
	if errors.Is(err, ErrOIDCProviderNotFound) {
		if static, ok := m.staticOIDCProviders[arn]; ok {
			return copyOIDCProviderRecord(static), nil
		}
	}
	return rec, err
}

// ListOIDCProviders enumerates all configured OIDC providers.
func (m *IAMManager) ListOIDCProviders(ctx context.Context) ([]*OIDCProviderRecord, error) {
	if m.oidcProviderStore == nil {
		return nil, fmt.Errorf("OIDC provider store not configured")
	}
	records, err := m.oidcProviderStore.ListProviders(ctx, m.getFilerAddress())
	if err != nil {
		return nil, err
	}
	// The store does not hold the config file's providers.
	seen := make(map[string]bool, len(records))
	for _, rec := range records {
		seen[rec.ARN] = true
	}
	for arn, static := range m.staticOIDCProviders {
		if !seen[arn] {
			records = append(records, copyOIDCProviderRecord(static))
		}
	}
	slices.SortFunc(records, func(a, b *OIDCProviderRecord) int { return strings.Compare(a.ARN, b.ARN) })
	return records, nil
}

// mutableOIDCProvider loads a stored provider for a change. A provider only
// the IAM config file defines is refused with ErrOIDCProviderStatic.
func (m *IAMManager) mutableOIDCProvider(ctx context.Context, arn string) (*OIDCProviderRecord, error) {
	rec, err := m.oidcProviderStore.GetProviderByARN(ctx, m.getFilerAddress(), arn)
	if errors.Is(err, ErrOIDCProviderNotFound) {
		if _, ok := m.staticOIDCProviders[arn]; ok {
			return nil, fmt.Errorf("%w: %s", ErrOIDCProviderStatic, arn)
		}
	}
	return rec, err
}

// errOIDCProviderUnchanged ends a changeOIDCProvider that has nothing to write.
var errOIDCProviderUnchanged = errors.New("OIDC provider is unchanged")

// changeOIDCProvider applies change to the stored provider as it is at the
// write, so that changes made through two servers at a time are both kept.
// change may run more than once. It returns the provider as written.
func (m *IAMManager) changeOIDCProvider(ctx context.Context, arn string, change func(rec *OIDCProviderRecord) error) (*OIDCProviderRecord, error) {
	var written *OIDCProviderRecord
	err := m.oidcProviderStore.UpdateProvider(ctx, m.getFilerAddress(), arn, func(current *OIDCProviderRecord) (*OIDCProviderRecord, error) {
		if current == nil {
			if _, ok := m.staticOIDCProviders[arn]; ok {
				return nil, fmt.Errorf("%w: %s", ErrOIDCProviderStatic, arn)
			}
			return nil, fmt.Errorf("%w: %s", ErrOIDCProviderNotFound, arn)
		}
		if err := change(current); err != nil {
			return nil, err
		}
		current.UpdatedAt = time.Now().UTC()
		written = current
		return current, nil
	})
	if err != nil {
		return nil, err
	}
	return written, nil
}

// CreateOIDCProvider persists a new IAM-managed OIDC provider record. Refuses
// to overwrite an existing record so callers see EntityAlreadyExists semantics.
func (m *IAMManager) CreateOIDCProvider(ctx context.Context, rec *OIDCProviderRecord) error {
	if m.oidcProviderStore == nil {
		return fmt.Errorf("OIDC provider store not configured")
	}
	if rec == nil {
		return fmt.Errorf("record cannot be nil")
	}
	if err := validateOIDCProviderRecord(rec); err != nil {
		return err
	}
	if _, static := m.staticOIDCProviders[rec.ARN]; static {
		return fmt.Errorf("%w: %s", ErrOIDCProviderAlreadyExists, rec.ARN)
	}
	now := time.Now().UTC()
	rec.CreatedAt = now
	rec.UpdatedAt = now
	if err := m.oidcProviderStore.UpdateProvider(ctx, m.getFilerAddress(), rec.ARN, func(current *OIDCProviderRecord) (*OIDCProviderRecord, error) {
		if current != nil {
			return nil, fmt.Errorf("%w: %s", ErrOIDCProviderAlreadyExists, rec.ARN)
		}
		return rec, nil
	}); err != nil {
		return err
	}
	m.refreshOIDCProvidersBestEffort(ctx, "CreateOIDCProvider", rec.ARN)
	m.emitOIDCAudit(ctx, OIDCAuditEventCreated, rec.ARN, rec.URL, nil)
	return nil
}

// DeleteOIDCProvider removes the IAM-managed record. Idempotent.
func (m *IAMManager) DeleteOIDCProvider(ctx context.Context, arn string) error {
	if m.oidcProviderStore == nil {
		return fmt.Errorf("OIDC provider store not configured")
	}
	if _, err := m.mutableOIDCProvider(ctx, arn); errors.Is(err, ErrOIDCProviderStatic) {
		return err
	}
	if err := m.oidcProviderStore.DeleteProvider(ctx, m.getFilerAddress(), arn); err != nil {
		return err
	}
	m.refreshOIDCProvidersBestEffort(ctx, "DeleteOIDCProvider", arn)
	m.emitOIDCAudit(ctx, OIDCAuditEventDeleted, arn, "", nil)
	return nil
}

// AddClientIDToOIDCProvider appends `clientID` to the provider's allowed
// audience list. Adding an existing client ID is a no-op (AWS-compat).
func (m *IAMManager) AddClientIDToOIDCProvider(ctx context.Context, arn, clientID string) error {
	if m.oidcProviderStore == nil {
		return fmt.Errorf("OIDC provider store not configured")
	}
	if clientID == "" {
		return fmt.Errorf("ClientID cannot be empty")
	}
	rec, err := m.changeOIDCProvider(ctx, arn, func(rec *OIDCProviderRecord) error {
		if slices.Contains(rec.ClientIDs, clientID) {
			return errOIDCProviderUnchanged // idempotent
		}
		if len(rec.ClientIDs) >= 100 {
			return fmt.Errorf("ClientIDList must contain at most 100 entries")
		}
		rec.ClientIDs = append(rec.ClientIDs, clientID)
		return nil
	})
	if errors.Is(err, errOIDCProviderUnchanged) {
		return nil
	}
	if err != nil {
		return err
	}
	m.refreshOIDCProvidersBestEffort(ctx, "AddClientIDToOIDCProvider", arn)
	m.emitOIDCAudit(ctx, OIDCAuditEventClientIDAdded, rec.ARN, rec.URL, map[string]string{"clientId": clientID})
	return nil
}

// RemoveClientIDFromOIDCProvider drops `clientID` from the allowed audience
// list. Removing a missing client ID is a no-op.
func (m *IAMManager) RemoveClientIDFromOIDCProvider(ctx context.Context, arn, clientID string) error {
	if m.oidcProviderStore == nil {
		return fmt.Errorf("OIDC provider store not configured")
	}
	rec, err := m.changeOIDCProvider(ctx, arn, func(rec *OIDCProviderRecord) error {
		if !slices.Contains(rec.ClientIDs, clientID) {
			return errOIDCProviderUnchanged // not present; no-op
		}
		rec.ClientIDs = slices.DeleteFunc(rec.ClientIDs, func(id string) bool { return id == clientID })
		return nil
	})
	if errors.Is(err, errOIDCProviderUnchanged) {
		return nil
	}
	if err != nil {
		return err
	}
	m.refreshOIDCProvidersBestEffort(ctx, "RemoveClientIDFromOIDCProvider", arn)
	m.emitOIDCAudit(ctx, OIDCAuditEventClientIDRemoved, rec.ARN, rec.URL, map[string]string{"clientId": clientID})
	return nil
}

// UpdateOIDCProviderThumbprints replaces the entire thumbprint list. AWS
// constrains the list to 1..5 entries when non-empty; we mirror that bound.
func (m *IAMManager) UpdateOIDCProviderThumbprints(ctx context.Context, arn string, thumbprints []string) error {
	if m.oidcProviderStore == nil {
		return fmt.Errorf("OIDC provider store not configured")
	}
	if len(thumbprints) > 5 {
		return fmt.Errorf("ThumbprintList must contain at most 5 entries, got %d", len(thumbprints))
	}
	for _, tp := range thumbprints {
		if !isValidSHA1Thumbprint(tp) {
			return fmt.Errorf("invalid thumbprint %q: must be 40-character SHA-1 hex", tp)
		}
	}
	rec, err := m.changeOIDCProvider(ctx, arn, func(rec *OIDCProviderRecord) error {
		rec.Thumbprints = append([]string(nil), thumbprints...)
		return nil
	})
	if err != nil {
		return err
	}
	m.refreshOIDCProvidersBestEffort(ctx, "UpdateOIDCProviderThumbprints", arn)
	m.emitOIDCAudit(ctx, OIDCAuditEventThumbprintsSet, rec.ARN, rec.URL, map[string]string{"count": fmt.Sprintf("%d", len(thumbprints))})
	return nil
}

// TagOIDCProvider merges the supplied tags into the provider's tag set.
func (m *IAMManager) TagOIDCProvider(ctx context.Context, arn string, tags map[string]string) error {
	if m.oidcProviderStore == nil {
		return fmt.Errorf("OIDC provider store not configured")
	}
	rec, err := m.changeOIDCProvider(ctx, arn, func(rec *OIDCProviderRecord) error {
		if rec.Tags == nil {
			rec.Tags = make(map[string]string, len(tags))
		}
		maps.Copy(rec.Tags, tags)
		return nil
	})
	if err != nil {
		return err
	}
	m.emitOIDCAudit(ctx, OIDCAuditEventTagsAdded, rec.ARN, rec.URL, map[string]string{"count": fmt.Sprintf("%d", len(tags))})
	return nil
}

// UntagOIDCProvider removes the named tags from the provider's tag set.
func (m *IAMManager) UntagOIDCProvider(ctx context.Context, arn string, keys []string) error {
	if m.oidcProviderStore == nil {
		return fmt.Errorf("OIDC provider store not configured")
	}
	rec, err := m.changeOIDCProvider(ctx, arn, func(rec *OIDCProviderRecord) error {
		for _, k := range keys {
			delete(rec.Tags, k)
		}
		return nil
	})
	if err != nil {
		return err
	}
	m.emitOIDCAudit(ctx, OIDCAuditEventTagsRemoved, rec.ARN, rec.URL, map[string]string{"count": fmt.Sprintf("%d", len(keys))})
	return nil
}

// validateOIDCProviderRecord enforces the invariants AWS imposes on the
// underlying CreateOpenIDConnectProvider call.
func validateOIDCProviderRecord(rec *OIDCProviderRecord) error {
	if rec.URL == "" {
		return fmt.Errorf("Url is required")
	}
	if rec.ARN == "" {
		return fmt.Errorf("ARN is required")
	}
	if len(rec.ClientIDs) == 0 {
		return fmt.Errorf("ClientIDList must contain at least one entry")
	}
	if len(rec.ClientIDs) > 100 {
		return fmt.Errorf("ClientIDList must contain at most 100 entries")
	}
	if len(rec.Thumbprints) > 5 {
		return fmt.Errorf("ThumbprintList must contain at most 5 entries")
	}
	for _, tp := range rec.Thumbprints {
		if !isValidSHA1Thumbprint(tp) {
			return fmt.Errorf("invalid thumbprint %q: must be 40-character SHA-1 hex", tp)
		}
	}
	return nil
}

// isValidSHA1Thumbprint returns true iff `s` is exactly 40 hex characters,
// matching the SHA-1 digest format AWS expects.
func isValidSHA1Thumbprint(s string) bool {
	if len(s) != 40 {
		return false
	}
	for _, r := range s {
		switch {
		case r >= '0' && r <= '9':
		case r >= 'a' && r <= 'f':
		case r >= 'A' && r <= 'F':
		default:
			return false
		}
	}
	return true
}

// IAMConfig holds configuration for all IAM components
type IAMConfig struct {
	// STS service configuration
	STS *sts.STSConfig `json:"sts"`

	// Policy engine configuration
	Policy *policy.PolicyEngineConfig `json:"policy"`

	// Role store configuration
	Roles *RoleStoreConfig `json:"roleStore"`

	// OIDCProviders configures the IAM-managed OIDC provider store. Optional;
	// if absent the manager defaults to an in-memory store.
	OIDCProviders *OIDCProviderStoreConfig `json:"oidcProviderStore,omitempty"`
}

// OIDCProviderStoreConfig holds OIDC provider store configuration.
type OIDCProviderStoreConfig struct {
	StoreType   string                 `json:"storeType"` // memory, filer
	StoreConfig map[string]interface{} `json:"storeConfig,omitempty"`
}

// RoleStoreConfig holds role store configuration
type RoleStoreConfig struct {
	// StoreType specifies the role store backend (memory, filer, etc.)
	StoreType string `json:"storeType"`

	// StoreConfig contains store-specific configuration
	StoreConfig map[string]interface{} `json:"storeConfig,omitempty"`
}

// UserStore defines the interface for retrieving IAM user policy attachments.
type UserStore interface {
	GetUser(ctx context.Context, username string) (*iam_pb.Identity, error)
}

// RoleDefinition defines a role with its trust policy and attached policies
type RoleDefinition struct {
	// RoleName is the name of the role
	RoleName string `json:"roleName"`

	// RoleArn is the full ARN of the role
	RoleArn string `json:"roleArn"`

	// TrustPolicy defines who can assume this role
	TrustPolicy *policy.PolicyDocument `json:"trustPolicy"`

	// AttachedPolicies lists the policy names attached to this role
	AttachedPolicies []string `json:"attachedPolicies"`

	// InlinePolicies are the policies that only this role has, by name. They
	// are read for each request, so a change is in force for the sessions that
	// the role already has. A document is not changed in place, only replaced.
	InlinePolicies map[string]*policy.PolicyDocument `json:"inlinePolicies,omitempty"`

	// Tags are the tags of the role, in the order they were added. A tag is not
	// changed in place, only replaced.
	Tags []*iam_pb.UserTag `json:"tags,omitempty"`

	// Description is an optional description of the role
	Description string `json:"description,omitempty"`

	// MaxSessionDuration is the upper bound (in seconds) on session length when
	// callers assume this role. Zero means "use the global STS default". When
	// set it must satisfy AWS bounds: 3600 ≤ MaxSessionDuration ≤ 43200.
	// Honoured by every way to assume a role.
	MaxSessionDuration int64 `json:"maxSessionDuration,omitempty"`

	// Source records where the role came from. RoleSourceStaticConfig marks a
	// role loaded from the IAM config file; empty means it was created at
	// runtime. Only static-config roles are pruned when they leave the file.
	Source string `json:"source,omitempty"`

	// CreatedAt is when the role was created through the IAM API. Zero for
	// roles loaded from the config file.
	CreatedAt time.Time `json:"createdAt,omitempty"`

	// RoleId uniquely identifies this role, as AWS's RoleId does. A role
	// deleted and created again under the same name gets a new ID, and a
	// session is honoured only while the role it was issued for still has
	// the ID the session carries — so a session outlives neither the role's
	// deletion nor a later role that reuses its name.
	RoleId string `json:"roleId,omitempty"`
}

// inlinePolicies returns the inline policies of a role, none for no role.
func (r *RoleDefinition) inlinePolicies() map[string]*policy.PolicyDocument {
	if r == nil {
		return nil
	}
	return r.InlinePolicies
}

// NewRoleID returns a fresh, random role ID in AWS's AROA form.
func NewRoleID() string {
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567"
	b := make([]byte, 17)
	if _, err := rand.Read(b); err != nil {
		panic(fmt.Sprintf("read random role id: %v", err))
	}
	for i := range b {
		b[i] = alphabet[int(b[i])%len(alphabet)]
	}
	return "AROA" + string(b)
}

// StaticRoleID is the ID of a role defined in the IAM config file. Such a
// role is created again at every start, so its ID is derived rather than
// random, to keep sessions valid across restarts. It is derived from the name
// and the trust policy together: a role removed from the file and replaced by
// a different one under the same name trusts different principals, and must
// not inherit the old role's sessions. Restoring the same role restores its ID.
func StaticRoleID(role *RoleDefinition) string {
	h := sha256.New()
	h.Write([]byte("static-role:" + role.RoleName + "\x00"))
	if role.TrustPolicy != nil {
		trust, err := json.Marshal(role.TrustPolicy)
		if err != nil {
			// A trust policy that cannot be encoded cannot be matched on
			// either; give the role an ID no session can carry.
			return NewRoleID()
		}
		h.Write(trust)
	}
	return "AROA" + strings.ToUpper(hex.EncodeToString(h.Sum(nil)))[:17]
}

// RoleSourceStaticConfig is the Source of a role loaded from the IAM config
// file.
const RoleSourceStaticConfig = "static-config"

// roleOfPrincipal returns the role that a principal names, nil if it names none
// or one that does not exist.
func (m *IAMManager) roleOfPrincipal(ctx context.Context, principal string) (*RoleDefinition, error) {
	roleName := utils.ExtractRoleNameFromPrincipal(principal)
	if roleName == "" {
		return nil, nil
	}
	role, err := m.roleStore.GetRole(ctx, m.getFilerAddress(), roleName)
	if errors.Is(err, ErrRoleNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("resolve role %s: %w", roleName, err)
	}
	return role, nil
}

// requestedRole returns the role that a caller asks for. One stored with another account
// than roleArn has does not exist, unless roleArn has none or the placeholder for it.
func (m *IAMManager) requestedRole(ctx context.Context, roleArn string) (*RoleDefinition, error) {
	requested := utils.ParseRoleARN(roleArn)
	role, err := m.roleStore.GetRole(ctx, m.getFilerAddress(), requested.RoleName)
	if err != nil {
		return nil, err
	}
	stored := m.roleAccountID(role)
	switch requested.AccountID {
	case "", iam.DefaultAccountID, stored:
		return role, nil
	}
	if stored != "" {
		glog.V(1).Infof("role %s is stored as %s, not as %s", requested.RoleName, role.RoleArn, roleArn)
		return nil, ErrRoleNotFound
	}
	return role, nil
}

// roleAccountID returns the account that a role is stored with, that of this server for
// the placeholder, and none for a role without one.
func (m *IAMManager) roleAccountID(role *RoleDefinition) string {
	account := utils.ParseRoleARN(role.RoleArn).AccountID
	if account == iam.DefaultAccountID {
		return m.accountID()
	}
	return account
}

// RoleARN returns the ARN of the role that roleArn names, with the account that the role
// is stored with. Without one, as CreateRole stores it, the role is of this server's.
func (m *IAMManager) RoleARN(roleArn string, role *RoleDefinition) string {
	account := m.roleAccountID(role)
	if account == "" {
		account = m.accountID()
	}
	return fmt.Sprintf("arn:aws:iam::%s:role/%s", account, utils.ExtractRoleNameFromArn(roleArn))
}

// ErrSessionRoleGone is wrapped when the role of a session was deleted, or replaced by
// one that reuses its name.
var ErrSessionRoleGone = errors.New("the role of the session no longer exists")

// SessionPolicies returns the names of the policies that a session has now, and the
// ARNs of SessionOwners. Where the session names those of its role, they are the ones
// attached to the role now. One that names none, as of a web identity, still names none:
// the evaluation then takes them from the role.
func (m *IAMManager) SessionPolicies(ctx context.Context, session *sts.SessionInfo) (names, owners []string, err error) {
	role, err := m.checkSessionRoleBinding(ctx, session)
	if err != nil {
		return nil, nil, err
	}
	names = session.Policies
	if role != nil && len(names) > 0 {
		names = role.AttachedPolicies
	}
	return names, m.sessionOwners(session, session.Principal, role), nil
}

// checkSessionRoleBinding returns the role of a session, nil if it is one of a user or
// claim-based. It refuses a session issued for a role that has since been deleted, or
// replaced by a role reusing its name: the role's current ID must be the one the session
// carries. A session issued before role IDs were recorded carries none, and goes by the
// name.
func (m *IAMManager) checkSessionRoleBinding(ctx context.Context, sessionInfo *sts.SessionInfo) (*RoleDefinition, error) {
	if sessionInfo == nil || sessionInfo.IsClaimBased() {
		return nil, nil
	}
	roleName := utils.ExtractRoleNameFromArn(sessionInfo.RoleArn)
	if roleName == "" {
		if name := utils.ExtractRoleNameFromPrincipal(sessionInfo.RoleArn); name != "" {
			// Earlier versions renewed a session this way, that of a user as well.
			return nil, fmt.Errorf("%w: the session does not tell whether %s is a role or a user", ErrSessionRoleGone, name)
		}
		return nil, nil
	}
	role, err := m.roleStore.GetRole(ctx, m.getFilerAddress(), roleName)
	if errors.Is(err, ErrRoleNotFound) {
		return nil, fmt.Errorf("%w: %s", ErrSessionRoleGone, roleName)
	}
	if err != nil {
		return nil, fmt.Errorf("resolve role %s for session: %w", roleName, err)
	}
	if sessionInfo.RoleId != "" && role.RoleId != sessionInfo.RoleId {
		return nil, fmt.Errorf("%w: it was an earlier role named %s", ErrSessionRoleGone, roleName)
	}
	return role, nil
}

// ActionRequest represents a request to perform an action
type ActionRequest struct {
	// Principal is the entity performing the action
	Principal string `json:"principal"`

	// Action is the action being requested
	Action string `json:"action"`

	// Resource is the resource being accessed
	Resource string `json:"resource"`

	// SessionToken for temporary credential validation
	SessionToken string `json:"sessionToken"`

	// RequestContext contains additional request information
	RequestContext map[string]interface{} `json:"requestContext,omitempty"`

	// OriginalGrants has the x-amz-grant-* headers as the client wrote them
	OriginalGrants map[string][]string `json:"originalGrants,omitempty"`

	// PolicyNames to evaluate (overrides role-based policies if present)
	PolicyNames []string `json:"policyNames,omitempty"`
}

// NewIAMManager creates a new IAM manager
func NewIAMManager() *IAMManager {
	return &IAMManager{}
}

// SetUserStore assigns the user store used to resolve IAM user policy attachments.
func (m *IAMManager) SetUserStore(store UserStore) {
	m.userStore = store
}

// LoadStaticPolicies installs the policies of the IAM config file. A persistent store
// gets them too: there they can be listed and attached, and servers without the file use them.
func (m *IAMManager) LoadStaticPolicies(ctx context.Context, policies map[string]*policy.PolicyDocument) {
	m.staticPolicies = make(map[string]*iam_pb.Policy, len(policies))
	for name, document := range policies {
		content, err := json.Marshal(document)
		if err != nil {
			glog.Warningf("Failed to encode policy %s: %v", name, err)
		}
		m.staticPolicies[name] = &iam_pb.Policy{Name: name, Content: string(content)}
	}
	m.unstoredPolicies.Store(&policies)
	if err := m.StoreStaticPolicies(ctx); err != nil {
		glog.Warningf("Failed to store the policies of the config file: %v", err)
	}
}

// StoreStaticPolicies brings the store up to date with the policies of the IAM config file, if
// LoadStaticPolicies could not.
func (m *IAMManager) StoreStaticPolicies(ctx context.Context) error {
	policies := m.unstoredPolicies.Load()
	if policies == nil {
		return nil
	}
	if !m.initialized {
		return fmt.Errorf("IAM manager not initialized")
	}
	if err := m.policyEngine.StoreConfigPolicies(ctx, *policies); err != nil {
		return err
	}
	m.unstoredPolicies.Store(nil)
	return nil
}

// StaticPolicies returns the policies of the IAM config file by name.
func (m *IAMManager) StaticPolicies() map[string]*iam_pb.Policy {
	return m.staticPolicies
}

// SyncRuntimePolicies makes the policies that the S3 server holds the ones that the
// policy engine of the advanced IAM authorizer evaluates, with any policy store. Those
// named in static come from config files.
func (m *IAMManager) SyncRuntimePolicies(ctx context.Context, policies []*iam_pb.Policy, static map[string]*iam_pb.Policy) error {
	if !m.initialized || m.policyEngine == nil {
		return nil
	}

	desiredPolicies := make(map[string]*policy.PolicyDocument, len(policies))
	for _, runtimePolicy := range policies {
		if runtimePolicy == nil || runtimePolicy.Name == "" {
			continue
		}
		// A persistent store keeps the mirrors beside the managed policies. They follow
		// the bucket (UpdateBucketPolicy), and a loaded copy can be older.
		if strings.HasPrefix(runtimePolicy.Name, "bucket-policy:") {
			continue
		}

		var document policy.PolicyDocument
		err := json.Unmarshal([]byte(runtimePolicy.Content), &document)
		if err == nil {
			err = policy.ValidatePolicyDocument(&document)
		}
		if err != nil {
			// An empty one of a config file only keeps its name taken.
			if _, isStatic := static[runtimePolicy.Name]; isStatic && runtimePolicy.Content == "" {
				desiredPolicies[runtimePolicy.Name] = nil
				continue
			}
			// Nobody can tell what the policy denies. The others are not affected.
			glog.Warningf("policy %q cannot be used, requests of whom it is attached to are refused: %v", runtimePolicy.Name, err)
			document = policy.PolicyDocument{}
			if err := json.Unmarshal([]byte(policy.UnusablePolicy), &document); err != nil {
				return err
			}
		}

		desiredPolicies[runtimePolicy.Name] = &document
	}
	m.policyEngine.SetRuntimePolicies(desiredPolicies)
	return nil
}

// Initialize initializes the IAM manager with all components
func (m *IAMManager) Initialize(config *IAMConfig, filerAddressProvider func() string) error {
	if config == nil {
		return fmt.Errorf("config cannot be nil")
	}

	// Store the filer address provider function
	m.filerAddressProvider = filerAddressProvider

	// Initialize STS service
	m.stsService = sts.NewSTSService()
	if err := m.stsService.Initialize(config.STS); err != nil {
		return fmt.Errorf("failed to initialize STS service: %w", err)
	}

	// CRITICAL SECURITY: Set trust policy validator to ensure proper role assumption validation
	m.stsService.SetTrustPolicyValidator(m)

	// Initialize policy engine
	m.policyEngine = policy.NewPolicyEngine()
	if err := m.policyEngine.InitializeWithProvider(config.Policy, m.filerAddressProvider); err != nil {
		return fmt.Errorf("failed to initialize policy engine: %w", err)
	}
	if m.grpcDialOption != nil {
		m.policyEngine.SetFilerClient(func(_ context.Context, streamingMode bool, fn func(filer_pb.SeaweedFilerClient) error) error {
			return pb.WithGrpcFilerClient(streamingMode, 0, pb.ServerAddress(m.getFilerAddress()), m.grpcDialOption, security.FilerAdminToken, fn)
		})
	}

	// Initialize role store
	roleStore, err := m.createRoleStoreWithProvider(config.Roles, m.filerAddressProvider)
	if err != nil {
		return fmt.Errorf("failed to initialize role store: %w", err)
	}
	passGrpcDialOption(roleStore, m.grpcDialOption)
	m.roleStore = roleStore

	// Initialize OIDC provider store
	if err := m.initOIDCProviderStore(config); err != nil {
		return fmt.Errorf("failed to initialize OIDC provider store: %w", err)
	}

	m.initialized = true
	return nil
}

// initOIDCProviderStore creates the OIDC provider store, and describes the
// providers under STS.Providers for the IAM API.
func (m *IAMManager) initOIDCProviderStore(config *IAMConfig) error {
	store, err := m.createOIDCProviderStore(config.OIDCProviders)
	if err != nil {
		return err
	}
	passGrpcDialOption(store, m.grpcDialOption)
	m.staticOIDCProviders = staticOIDCProviderRecords(config.STS)
	m.installOIDCProviderStore(store)
	return nil
}

// installOIDCProviderStore makes store the manager's OIDC provider store.
//
// The IAM config file's providers are reported by the IAM API alongside the
// stored ones, but are never written to the store: STS prefers a provider
// built from a record, and a record lacks settings such as roleMapping and
// jwksUri. A persistent store may also be shared by S3 servers with different
// config files, and would keep a provider that has left its file. Those
// providers stay in memory (staticOIDCProviders) and STS keeps serving them
// from its static configuration; the store holds only providers created
// through the IAM API, and those are loaded into STS here.
//
// A provider stored under the same ARN as a config-file provider takes
// precedence, in the IAM API as in STS, which already prefers IAM-managed
// providers so that an API call can shadow a bootstrap entry. Deleting the
// stored provider brings the config-file one back.
func (m *IAMManager) installOIDCProviderStore(store OIDCProviderStore) {
	// Cancel the old store's retry and switch stores in one step, so a failed
	// refresh of the old store cannot start a retry after the cancel.
	m.oidcRetryMu.Lock()
	m.stopOIDCRetryLocked()
	m.oidcProviderStore = store
	m.oidcRetryMu.Unlock()
	// The metadata subscription only reports changes made from now on, so
	// providers already in the store would stay unknown until one changes; a
	// failed load is retried (RefreshOIDCProvidersFromStore).
	if err := m.RefreshOIDCProvidersFromStore(context.Background()); err != nil {
		glog.Warningf("load OIDC providers from the store at startup: %v; retrying in the background", err)
	}
}

// startOIDCRetry retries loading store in the background until it succeeds.
// A store that is no longer current gets no retry: nothing would cancel it,
// and its eventual success would replace the current store's providers. When
// a retry is already running, it is asked to run once more instead, because
// it may already have listed a snapshot older than this failure.
func (m *IAMManager) startOIDCRetry(store OIDCProviderStore) {
	m.oidcRetryMu.Lock()
	defer m.oidcRetryMu.Unlock()
	if store != m.oidcProviderStore {
		return
	}
	if m.oidcRetryGen != 0 {
		m.oidcRetryAgain = true
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	m.oidcRetrySeq++
	gen := m.oidcRetrySeq
	m.cancelOIDCLoad, m.oidcRetryGen = cancel, gen
	bounds := oidcHydrateRetry // read here, not in the goroutine: it outlives its caller
	go func() {
		defer cancel()
		for {
			m.retryOIDCProviderLoad(ctx, store, bounds)
			m.oidcRetryMu.Lock()
			if m.oidcRetryGen != gen {
				m.oidcRetryMu.Unlock()
				return // cancelled: another store was installed
			}
			if m.oidcRetryAgain && ctx.Err() == nil {
				m.oidcRetryAgain = false
				m.oidcRetryMu.Unlock()
				continue
			}
			m.cancelOIDCLoad, m.oidcRetryGen, m.oidcRetryAgain = nil, 0, false
			m.oidcRetryMu.Unlock()
			return
		}
	}()
}

// stopOIDCRetryLocked cancels a running retry, as installing another store
// must. The caller holds oidcRetryMu.
func (m *IAMManager) stopOIDCRetryLocked() {
	if m.cancelOIDCLoad != nil {
		m.cancelOIDCLoad()
	}
	m.cancelOIDCLoad, m.oidcRetryGen, m.oidcRetryAgain = nil, 0, false
}

// currentOIDCProviderStore is the installed store, read under oidcRetryMu.
func (m *IAMManager) currentOIDCProviderStore() OIDCProviderStore {
	m.oidcRetryMu.Lock()
	defer m.oidcRetryMu.Unlock()
	return m.oidcProviderStore
}

// staticOIDCProviderRecords describes the enabled OIDC providers of the IAM
// config file as provider records.
func staticOIDCProviderRecords(stsConfig *sts.STSConfig) map[string]*OIDCProviderRecord {
	out := map[string]*OIDCProviderRecord{}
	if stsConfig == nil {
		return out
	}
	for _, pc := range stsConfig.Providers {
		if pc == nil || !pc.Enabled || pc.Type != sts.ProviderTypeOIDC {
			continue
		}
		issuer, _ := pc.Config["issuer"].(string)
		if issuer == "" {
			glog.Warningf("OIDC provider %s in static config has empty issuer; skipping", pc.Name)
			continue
		}
		arn, err := DeriveOIDCProviderARN(stsConfig.AccountId, issuer)
		if err != nil {
			glog.Warningf("derive ARN for static OIDC provider %s: %v", pc.Name, err)
			continue
		}
		out[arn] = &OIDCProviderRecord{
			AccountID:               stsConfig.AccountId,
			ARN:                     arn,
			URL:                     issuer,
			ClientIDs:               extractClientIDs(pc.Config),
			Thumbprints:             extractStringList(pc.Config, "thumbprints"),
			AllowedPrincipalTagKeys: extractStringList(pc.Config, "allowedPrincipalTagKeys"),
			PolicyClaim:             extractString(pc.Config, "policyClaim"),
			// No CreatedAt: a config-file provider has no creation time the
			// server could report consistently across restarts.
		}
	}
	return out
}

// oidcHydrateRetry bounds the backoff between startup load attempts.
var oidcHydrateRetry = struct{ initial, max time.Duration }{initial: time.Second, max: 30 * time.Second}

// retryOIDCProviderLoad retries loading store, the store it was started for,
// until it succeeds or ctx is cancelled because another store was installed.
// It calls refreshOIDCProvidersFrom, not RefreshOIDCProvidersFromStore, so it
// never schedules a retry of its own.
func (m *IAMManager) retryOIDCProviderLoad(ctx context.Context, store OIDCProviderStore, bounds struct{ initial, max time.Duration }) {
	delay := bounds.initial
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
		err := m.refreshOIDCProvidersFrom(ctx, store)
		if err == nil {
			glog.V(0).Infof("loaded OIDC providers from the store after retrying")
			return
		}
		glog.V(1).Infof("load OIDC providers from the store: %v; retrying in %v", err, delay)
		if delay *= 2; delay > bounds.max {
			delay = bounds.max
		}
	}
}

// refreshOIDCProvidersBestEffort calls RefreshOIDCProvidersFromStore and
// logs a warning on failure. The IAM API call has already succeeded by the
// time we get here, so a refresh failure must not surface to the caller —
// the worst case is that the local instance keeps the stale runtime view
// until a peer's metadata-subscribe event triggers another refresh.
func (m *IAMManager) refreshOIDCProvidersBestEffort(ctx context.Context, op, arn string) {
	if err := m.RefreshOIDCProvidersFromStore(ctx); err != nil {
		glog.Warningf("refresh OIDC providers after %s on %s: %v", op, arn, err)
	}
}

// RefreshOIDCProvidersFromStore reloads every OIDCProviderRecord from the
// configured store and pushes the resulting runtime providers into the STS
// service so AssumeRoleWithWebIdentity sees the latest set without a
// restart. Safe to call when no store is configured (returns nil) and when
// the store is empty (clears the IAM-managed map). Records with empty URLs
// or invalid configuration are logged and skipped so a single bad entry
// does not stop the rest from refreshing.
//
// A refresh that fails keeps retrying in the background until the store
// answers. Every caller needs that: a metadata-subscription event reports each
// change ONCE, so a refresh that found the filer unreachable on it would leave
// a peer's new provider untrusted, or a deleted one trusted, until an unrelated
// later change; the refresh after a local IAM API mutation and the startup load
// have the same shape. At most one retry runs.
func (m *IAMManager) RefreshOIDCProvidersFromStore(ctx context.Context) error {
	store := m.currentOIDCProviderStore()
	err := m.refreshOIDCProvidersFrom(ctx, store)
	if err != nil && store != nil {
		m.startOIDCRetry(store)
	}
	return err
}

// refreshOIDCProvidersFrom is RefreshOIDCProvidersFromStore for a given store.
func (m *IAMManager) refreshOIDCProvidersFrom(ctx context.Context, store OIDCProviderStore) error {
	if store == nil || m.stsService == nil {
		return nil
	}
	// Refreshes run concurrently: after an IAM API change, on a peer's change
	// and in the startup retry. Unserialized, a refresh that read the store
	// before a DeleteOIDCProvider could finish after that call's own refresh
	// and keep the deleted provider trusted.
	m.oidcRefreshMu.Lock()
	defer m.oidcRefreshMu.Unlock()
	records, err := store.ListProviders(ctx, m.getFilerAddress())
	if err != nil {
		return fmt.Errorf("list OIDC providers: %w", err)
	}
	// A snapshot of a store that has since been replaced must not replace the
	// current store's providers: a retry is cancelled when another store is
	// installed, and a refresh may have listed the old store just before.
	if err := ctx.Err(); err != nil {
		return err
	}
	if store != m.currentOIDCProviderStore() {
		return fmt.Errorf("list OIDC providers: the store was replaced during the refresh")
	}
	byIssuer := make(map[string][]sts.ScopedOIDCProvider, len(records))
	if m.oidcManagedProviders == nil {
		m.oidcManagedProviders = make(map[string]*oidcManagedProvider)
	}
	seen := make(map[string]struct{}, len(records))
	for _, rec := range records {
		if rec == nil || rec.URL == "" {
			continue
		}
		key := rec.ARN
		if key == "" {
			key = rec.URL + "\x00" + rec.AccountID
		}
		seen[key] = struct{}{}
		fingerprint := oidcProviderFingerprint(rec)
		cached := m.oidcManagedProviders[key]
		var provider *oidc.OIDCProvider
		if cached != nil && cached.fingerprint == fingerprint {
			provider = cached.provider
		} else {
			var err error
			provider, err = buildOIDCProviderFromRecord(rec)
			if err != nil {
				delete(m.oidcManagedProviders, key)
				glog.Warningf("skip refreshing OIDC provider %s: %v", rec.ARN, err)
				continue
			}
			m.oidcManagedProviders[key] = &oidcManagedProvider{fingerprint: fingerprint, provider: provider}
		}
		// Multiple records may share an issuer when each is scoped to a
		// different account; STS picks the right one at validation time
		// based on the role being assumed. See lookupOIDCProviderForAccount.
		byIssuer[rec.URL] = append(byIssuer[rec.URL], sts.ScopedOIDCProvider{
			AccountID: rec.AccountID,
			Provider:  provider,
		})
	}
	for key := range m.oidcManagedProviders {
		if _, ok := seen[key]; !ok {
			delete(m.oidcManagedProviders, key)
		}
	}
	m.stsService.SetIAMManagedOIDCProviders(byIssuer)
	return nil
}

// oidcManagedProvider is a runtime provider together with the fingerprint of
// the record it was built from.
type oidcManagedProvider struct {
	fingerprint string
	provider    *oidc.OIDCProvider
}

// oidcProviderFingerprint identifies the record content a provider was built
// from, so a refresh rebuilds the provider only when that content changed.
func oidcProviderFingerprint(rec *OIDCProviderRecord) string {
	key, _ := json.Marshal(struct {
		ARN                     string
		AccountID               string
		URL                     string
		ClientIDs               []string
		Thumbprints             []string
		AllowedPrincipalTagKeys []string
		PolicyClaim             string
	}{rec.ARN, rec.AccountID, rec.URL, rec.ClientIDs, rec.Thumbprints, rec.AllowedPrincipalTagKeys, rec.PolicyClaim})
	sum := sha256.Sum256(key)
	return hex.EncodeToString(sum[:])
}

// buildOIDCProviderFromRecord turns a stored record into a runtime
// OIDCProvider. The provider name is the ARN so re-registration is
// idempotent and never collides with static-config entries.
func buildOIDCProviderFromRecord(rec *OIDCProviderRecord) (*oidc.OIDCProvider, error) {
	if rec == nil {
		return nil, fmt.Errorf("record cannot be nil")
	}
	cfg := &oidc.OIDCConfig{
		Issuer:                  rec.URL,
		ClientIDs:               append([]string(nil), rec.ClientIDs...),
		Thumbprints:             append([]string(nil), rec.Thumbprints...),
		AllowedPrincipalTagKeys: append([]string(nil), rec.AllowedPrincipalTagKeys...),
		PolicyClaim:             rec.PolicyClaim,
	}
	provider := oidc.NewOIDCProvider(rec.ARN)
	if err := provider.Initialize(cfg); err != nil {
		return nil, err
	}
	return provider, nil
}

// createOIDCProviderStore selects an OIDCProviderStore implementation. Defaults
// to memory; "filer" requires a filerAddressProvider to be configured.
func (m *IAMManager) createOIDCProviderStore(cfg *OIDCProviderStoreConfig) (OIDCProviderStore, error) {
	if cfg == nil || cfg.StoreType == "" || cfg.StoreType == "memory" {
		return NewMemoryOIDCProviderStore(), nil
	}
	if cfg.StoreType == "filer" {
		return NewFilerOIDCProviderStore(cfg.StoreConfig, m.filerAddressProvider), nil
	}
	return nil, fmt.Errorf("unsupported OIDC provider store type: %s", cfg.StoreType)
}

// extractClientIDs reads clientId and the clientIds list from the provider's
// static config map. A provider accepts both, see OIDCProvider.AllowedAudiences.
func extractClientIDs(cfg map[string]interface{}) []string {
	if cfg == nil {
		return nil
	}
	var out []string
	if id := extractString(cfg, "clientId"); id != "" {
		out = append(out, id)
	}
	for _, id := range extractStringList(cfg, "clientIds") {
		if !slices.Contains(out, id) {
			out = append(out, id)
		}
	}
	return out
}

// extractStringList reads a JSON string array out of the provider's static
// config map and returns the non-empty entries. Returns nil when the key is
// missing, the value is the wrong shape, or every entry is empty.
func extractStringList(cfg map[string]interface{}, key string) []string {
	if cfg == nil {
		return nil
	}
	list, ok := cfg[key].([]interface{})
	if !ok {
		return nil
	}
	out := make([]string, 0, len(list))
	for _, v := range list {
		if s, ok := v.(string); ok && s != "" {
			out = append(out, s)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// extractString reads a single string field from the provider's static
// config map; missing or non-string values produce "".
func extractString(cfg map[string]interface{}, key string) string {
	if cfg == nil {
		return ""
	}
	s, _ := cfg[key].(string)
	return s
}

// getFilerAddress returns the current filer address using the provider function
func (m *IAMManager) getFilerAddress() string {
	if m.filerAddressProvider != nil {
		return m.filerAddressProvider()
	}
	return "" // Fallback to empty string if no provider is set
}

// createRoleStoreWithProvider creates a role store with a filer address provider function
func (m *IAMManager) createRoleStoreWithProvider(config *RoleStoreConfig, filerAddressProvider func() string) (RoleStore, error) {
	if config == nil {
		// Default to generic cached filer role store when no config provided
		return NewGenericCachedRoleStore(nil, filerAddressProvider)
	}

	switch config.StoreType {
	case "", "filer":
		// Check if caching is explicitly disabled
		if config.StoreConfig != nil {
			if noCache, ok := config.StoreConfig["noCache"].(bool); ok && noCache {
				return NewFilerRoleStore(config.StoreConfig, filerAddressProvider)
			}
		}
		// Default to generic cached filer store for better performance
		return NewGenericCachedRoleStore(config.StoreConfig, filerAddressProvider)
	case "cached-filer", "generic-cached":
		return NewGenericCachedRoleStore(config.StoreConfig, filerAddressProvider)
	case "memory":
		return NewMemoryRoleStore(), nil
	default:
		return nil, fmt.Errorf("unsupported role store type: %s", config.StoreType)
	}
}

// RegisterIdentityProvider registers an identity provider of the IAM config file
func (m *IAMManager) RegisterIdentityProvider(provider providers.IdentityProvider) error {
	if !m.initialized {
		return fmt.Errorf("IAM manager not initialized")
	}

	if err := m.stsService.RegisterProvider(provider); err != nil {
		return err
	}
	if oidcProvider, ok := provider.(*oidc.OIDCProvider); ok {
		m.addStaticOIDCProvider(oidcProvider)
	}
	return nil
}

// addStaticOIDCProvider describes a registered provider for the IAM API, like
// those under STS.Providers, so that the API cannot replace it either.
func (m *IAMManager) addStaticOIDCProvider(provider *oidc.OIDCProvider) {
	arn, err := DeriveOIDCProviderARN(m.stsService.Config.AccountId, provider.GetIssuer())
	if err != nil {
		glog.Warningf("derive ARN for OIDC provider %s: %v", provider.Name(), err)
		return
	}
	cfg := provider.GetConfig()
	static := &OIDCProviderRecord{
		// No AccountID: these providers are for the roles of any account.
		ARN:                     arn,
		URL:                     cfg.Issuer,
		ClientIDs:               provider.AllowedAudiences(),
		Thumbprints:             cfg.Thumbprints,
		AllowedPrincipalTagKeys: cfg.AllowedPrincipalTagKeys,
		PolicyClaim:             cfg.PolicyClaim,
	}
	if existing, ok := m.staticOIDCProviders[arn]; ok {
		static.AccountID = existing.AccountID
	}
	m.staticOIDCProviders[arn] = static
}

// CreatePolicy creates a new policy of the IAM config file
func (m *IAMManager) CreatePolicy(ctx context.Context, filerAddress string, name string, policyDoc *policy.PolicyDocument) error {
	if !m.initialized {
		return fmt.Errorf("IAM manager not initialized")
	}

	return m.policyEngine.AddPolicy(filerAddress, name, policyDoc)
}

// CreateRole creates a new role with trust policy and attached policies
func (m *IAMManager) CreateRole(ctx context.Context, filerAddress string, roleName string, roleDef *RoleDefinition) error {
	if !m.initialized {
		return fmt.Errorf("IAM manager not initialized")
	}
	if err := PrepareRoleDefinition(roleName, roleDef); err != nil {
		return err
	}
	if roleDef.RoleId == "" {
		roleDef.RoleId = NewRoleID()
	}

	// Store role definition
	return m.roleStore.StoreRole(ctx, "", roleName, roleDef)
}

// UpdateRole changes a role atomically in the role store (see
// RoleStore.UpdateRole). update receives the role's current definition, nil
// when it does not exist, and what it changes is validated like CreateRole's;
// a nil result deletes the role.
// The IAM API's role actions use it, so a change made on one S3 server is
// neither lost to a concurrent change on another nor written over a delete.
func (m *IAMManager) UpdateRole(ctx context.Context, roleName string, update RoleUpdate) error {
	if !m.initialized {
		return fmt.Errorf("IAM manager not initialized")
	}
	return m.roleStore.UpdateRole(ctx, "", roleName, func(current *RoleDefinition) (*RoleDefinition, error) {
		var stored *policy.PolicyDocument
		var listedID string
		if current != nil {
			stored = current.TrustPolicy
			if current.RoleId == "" {
				// Earlier versions stored none. It keeps the one it is listed with.
				listedID = StaticRoleID(current)
			}
		}
		next, err := update(current)
		if err != nil || next == nil {
			return next, err
		}
		if next.RoleId == "" {
			next.RoleId = listedID
		}
		// A trust policy stored before it would be refused does not block other changes.
		trust := next.TrustPolicy
		if trust == stored {
			next.TrustPolicy = nil
		}
		err = PrepareRoleDefinition(roleName, next)
		next.TrustPolicy = trust
		if err != nil {
			return nil, err
		}
		return next, nil
	})
}

// PrepareRoleDefinition applies CreateRole's defaults and validation to a role
// about to be stored or loaded.
func PrepareRoleDefinition(roleName string, roleDef *RoleDefinition) error {
	if roleName == "" {
		return fmt.Errorf("role name cannot be empty")
	}
	if roleDef == nil {
		return fmt.Errorf("role definition cannot be nil")
	}
	if prefix := sts.UserSessionRoleName(""); strings.HasPrefix(roleName, prefix) {
		return fmt.Errorf("role names that begin with %s are for the sessions of users", prefix)
	}
	if roleDef.RoleName == "" {
		roleDef.RoleName = roleName
	}

	// Set role ARN if not provided. It names no account, but keeps the field:
	// without it the AWS SDKs do not take the string for an ARN.
	if roleDef.RoleArn == "" {
		roleDef.RoleArn = fmt.Sprintf("arn:aws:iam:::role/%s", roleName)
	}

	// Validate trust policy
	if roleDef.TrustPolicy != nil {
		if err := policy.ValidateTrustPolicyDocument(roleDef.TrustPolicy); err != nil {
			return fmt.Errorf("invalid trust policy: %w", err)
		}
	}
	for name, document := range roleDef.InlinePolicies {
		if err := ValidateInlinePolicy(document); err != nil {
			return fmt.Errorf("invalid inline policy %s: %w", name, err)
		}
	}

	if roleDef.MaxSessionDuration != 0 {
		return ValidateMaxSessionDuration(roleDef.MaxSessionDuration)
	}
	return nil
}

// ValidateMaxSessionDuration checks the longest session of a role, in seconds, against
// the bounds of AWS: 1h..12h.
func ValidateMaxSessionDuration(seconds int64) error {
	if seconds < 3600 || seconds > 43200 {
		return fmt.Errorf("MaxSessionDuration must be between 3600 and 43200 seconds, got %d", seconds)
	}
	return nil
}

// ValidateInlinePolicy checks an inline policy of a role. It is for the role, so it
// cannot name a principal.
func ValidateInlinePolicy(document *policy.PolicyDocument) error {
	if err := policy.ValidatePolicyDocument(document); err != nil {
		return err
	}
	for _, statement := range document.Statement {
		if statement.Principal != nil || statement.NotPrincipal != nil {
			return errors.New("policy document should not specify a principal")
		}
	}
	return nil
}

// LoadStaticRoles installs the roles of the IAM config file.
//
// An in-memory store holds them as records, as it always has. A persistent
// store never does: it outlives this process and may be shared by S3 servers
// with different config files, so a record written from one file would
// outlive its removal from that file and be honoured by every server. Those
// roles are served from memory instead, ahead of the store, and cannot be
// changed or deleted through the store (ErrRoleStatic). A role stored under
// the same name takes precedence. They report no creation time.
func (m *IAMManager) LoadStaticRoles(ctx context.Context, roles []*RoleDefinition) {
	defs := make(map[string]*RoleDefinition, len(roles))
	for _, role := range roles {
		if role == nil {
			continue
		}
		role.Source = RoleSourceStaticConfig
		if role.RoleId == "" {
			role.RoleId = StaticRoleID(role)
		}
		if err := PrepareRoleDefinition(role.RoleName, role); err != nil {
			glog.Warningf("Failed to load role %s: %v", role.RoleName, err)
			continue
		}
		defs[role.RoleName] = role
	}
	m.staticRoles = defs
	m.installRoleStore(ctx, m.roleStore)
}

// installRoleStore makes store the role store, with the config-file roles
// installed in it as LoadStaticRoles describes, so a store set after startup
// behaves like the one set at startup.
func (m *IAMManager) installRoleStore(ctx context.Context, store RoleStore) {
	if overlay, ok := store.(*staticRoleOverlay); ok {
		store = overlay.inner
	}
	if store == nil || m.staticRoles == nil {
		m.roleStore = store
		return
	}
	if _, inMemory := store.(*MemoryRoleStore); inMemory {
		for name, role := range m.staticRoles {
			if err := store.StoreRole(ctx, "", name, role); err != nil {
				glog.Warningf("Failed to create role %s: %v", name, err)
			}
		}
		m.roleStore = store
		return
	}
	m.roleStore = &staticRoleOverlay{static: m.staticRoles, inner: store}
}

// GetRole retrieves a role definition by name.
// ListRoles returns every stored role definition.
func (m *IAMManager) ListRoles(ctx context.Context) ([]*RoleDefinition, error) {
	if !m.initialized {
		return nil, fmt.Errorf("IAM manager not initialized")
	}
	names, err := m.roleStore.ListRoles(ctx, m.getFilerAddress())
	if err != nil {
		return nil, fmt.Errorf("list roles: %w", err)
	}
	roles := make([]*RoleDefinition, 0, len(names))
	for _, name := range names {
		role, err := m.roleStore.GetRole(ctx, m.getFilerAddress(), name)
		if errors.Is(err, ErrRoleNotFound) {
			continue // deleted between list and read
		}
		if err != nil {
			return nil, fmt.Errorf("get role %s: %w", name, err)
		}
		roles = append(roles, role)
	}
	return roles, nil
}

// DeleteRole removes a role definition.
func (m *IAMManager) DeleteRole(ctx context.Context, roleName string) error {
	if !m.initialized {
		return fmt.Errorf("IAM manager not initialized")
	}
	if roleName == "" {
		return fmt.Errorf("role name cannot be empty")
	}
	return m.roleStore.DeleteRole(ctx, m.getFilerAddress(), roleName)
}

// InvalidateRoleCache drops any cached role definitions, so a change written
// to the store by a peer is seen on the next lookup rather than after the
// cache TTL.
func (m *IAMManager) InvalidateRoleCache() {
	if cached, ok := m.roleStore.(interface{ ClearCache() }); ok {
		cached.ClearCache()
	}
}

// RoleStoreDirectory is the filer directory the role store keeps roles in,
// its configured basePath; empty when the store is not filer-backed. S3
// servers watch it to drop cached roles when a peer changes one.
func (m *IAMManager) RoleStoreDirectory() string {
	store := m.roleStore
	if overlay, ok := store.(*staticRoleOverlay); ok {
		store = overlay.inner
	}
	if cached, ok := store.(*GenericCachedRoleStore); ok {
		store = cached.adapter.store
	}
	if filerStore, ok := store.(*FilerRoleStore); ok {
		return filerStore.basePath
	}
	return ""
}

// OIDCProviderStoreDirectory is RoleStoreDirectory for the OIDC provider store.
func (m *IAMManager) OIDCProviderStoreDirectory() string {
	if filerStore, ok := m.currentOIDCProviderStore().(*FilerOIDCProviderStore); ok {
		return filerStore.basePath
	}
	return ""
}

func (m *IAMManager) GetRole(ctx context.Context, roleName string) (*RoleDefinition, error) {
	if !m.initialized {
		return nil, fmt.Errorf("IAM manager not initialized")
	}
	if roleName == "" {
		return nil, fmt.Errorf("role name cannot be empty")
	}

	return m.roleStore.GetRole(ctx, m.getFilerAddress(), roleName)
}

// UpdateBucketPolicy updates the policy for a bucket
func (m *IAMManager) UpdateBucketPolicy(ctx context.Context, bucketName string, policyJSON []byte) error {
	if !m.initialized {
		return fmt.Errorf("IAM manager not initialized")
	}

	if bucketName == "" {
		return fmt.Errorf("bucket name cannot be empty")
	}

	// Parse the policy document handled by the IAM policy engine
	var policyDoc policy.PolicyDocument
	if err := json.Unmarshal(policyJSON, &policyDoc); err != nil {
		return fmt.Errorf("invalid policy JSON: %w", err)
	}

	// Store the policy with a special prefix to distinguish from IAM policies
	policyName := "bucket-policy:" + bucketName
	return m.policyEngine.AddPolicy(m.getFilerAddress(), policyName, &policyDoc)
}

// EnsureBucketPolicy stores the policy for a bucket unless its mirror is the
// same already, backfilling policies that predate the IAM integration (the
// metadata subscription only sees changes) and replacing a mirror that an
// update did not reach. Repeat calls cost one cached read. Returns whether a
// write happened, so the caller can reconcile a write that raced a concurrent
// change. Without a policyJSON the bucket has no policy, and a mirror is removed.
func (m *IAMManager) EnsureBucketPolicy(ctx context.Context, bucketName string, policyJSON []byte) (bool, error) {
	if !m.initialized {
		return false, fmt.Errorf("IAM manager not initialized")
	}

	if bucketName == "" {
		return false, fmt.Errorf("bucket name cannot be empty")
	}

	existing, err := m.policyEngine.GetPolicy(ctx, m.getFilerAddress(), "bucket-policy:"+bucketName)
	if len(policyJSON) == 0 {
		if policy.IsPolicyNotFound(err) {
			return false, nil
		}
		err = m.RemoveBucketPolicy(ctx, bucketName)
		return err == nil, err
	}
	if err == nil && existing != nil {
		var wanted policy.PolicyDocument
		if err := json.Unmarshal(policyJSON, &wanted); err != nil {
			return false, fmt.Errorf("invalid policy JSON: %w", err)
		}
		// Compared as JSON: a stored list can be nil or empty.
		mirrored, err := json.Marshal(existing)
		if err != nil {
			return false, err
		}
		if stored, err := json.Marshal(&wanted); err != nil || bytes.Equal(mirrored, stored) {
			return false, err
		}
	}

	if err := m.UpdateBucketPolicy(ctx, bucketName, policyJSON); err != nil {
		return false, err
	}
	return true, nil
}

// RemoveBucketPolicy deletes the stored policy for a bucket. Removing a
// policy that was never stored is a success.
func (m *IAMManager) RemoveBucketPolicy(ctx context.Context, bucketName string) error {
	if !m.initialized {
		return fmt.Errorf("IAM manager not initialized")
	}

	if bucketName == "" {
		return fmt.Errorf("bucket name cannot be empty")
	}

	return m.policyEngine.DeletePolicy(ctx, m.getFilerAddress(), "bucket-policy:"+bucketName)
}

// AssumeRoleWithWebIdentity assumes a role using web identity (OIDC)
func (m *IAMManager) AssumeRoleWithWebIdentity(ctx context.Context, request *sts.AssumeRoleWithWebIdentityRequest) (*sts.AssumeRoleResponse, error) {
	if !m.initialized {
		return nil, fmt.Errorf("IAM manager not initialized")
	}

	// Claim-based mode bypasses role lookup and trust policy entirely; the
	// STS service handles the policy resolution from the JWT itself. Account
	// scoping still applies but at the provider-resolution layer in Phase 3c
	// (we'll plug that in once a multi-account assume path lands).
	if sts.IsClaimBasedPolicyRoleArn(request.RoleArn) {
		return m.stsService.AssumeRoleWithWebIdentity(ctx, request)
	}

	// Before the role is looked up: what an unverified caller is told does not
	// depend on it. STS validates the token again with the provider for its account.
	if err := m.stsService.CheckWebIdentityToken(ctx, request.WebIdentityToken); err != nil {
		return nil, fmt.Errorf("failed to validate web identity token: %w", err)
	}
	roleDef, err := m.requestedRole(ctx, request.RoleArn)
	if err != nil {
		return nil, webIdentityRoleError(utils.ExtractRoleNameFromArn(request.RoleArn), err)
	}
	// STS takes the account whose provider validates the token from the ARN.
	request.RoleArn = m.RoleARN(request.RoleArn, roleDef)

	// Account scoping: when the role lives in account A, the OIDC provider
	// validating the token must be either global (AccountID="") or also live
	// in account A.
	if err := m.enforceProviderAccountScope(ctx, request); err != nil {
		return nil, fmt.Errorf("%w: %w", sts.ErrTypedRoleAssumptionDenied, err)
	}
	// The provider for that account can refuse a token that another one accepts.
	if _, _, err := m.stsService.ValidateWebIdentityTokenForAccount(ctx, request.WebIdentityToken, utils.ParseRoleARN(request.RoleArn).AccountID); err != nil {
		if errors.Is(err, sts.ErrTypedTokenExpired) {
			return nil, fmt.Errorf("failed to validate web identity token: %w", err)
		}
		return nil, fmt.Errorf("%w: %w", sts.ErrTypedRoleAssumptionDenied, err)
	}

	// Validate trust policy before allowing STS to assume the role
	ctx = sts.WithRequestedSession(ctx, request.RoleSessionName, request.DurationSeconds)
	if err := m.validateTrustPolicyForWebIdentity(ctx, roleDef, request.RoleArn, request.WebIdentityToken, request.DurationSeconds); err != nil {
		return nil, fmt.Errorf("%w: trust policy validation failed: %w", sts.ErrTypedRoleAssumptionDenied, err)
	}

	// Apply role-level MaxSessionDuration cap. The STS service still applies
	// the global MaxSessionLength and the source-token-expiry cap on top of
	// this; per-role takes precedence whenever it is the tightest bound.
	request.DurationSeconds = capDurationByRole(request.DurationSeconds, roleDef.MaxSessionDuration, m.defaultTokenDurationSeconds(), m.maxSessionLengthSeconds())
	request.RoleId = roleDef.RoleId

	// Use STS service to assume the role
	return m.stsService.AssumeRoleWithWebIdentity(ctx, request)
}

// webIdentityRoleError tells a role that does not exist from one that could not be read.
func webIdentityRoleError(roleName string, err error) error {
	if roleName != "" && !errors.Is(err, ErrRoleNotFound) {
		return fmt.Errorf("%w: %w", sts.ErrTypedInternal, err)
	}
	return fmt.Errorf("%w: role not found: %s", sts.ErrTypedRoleAssumptionDenied, roleName)
}

// enforceProviderAccountScope checks that the OIDC provider matching the
// token's issuer is registered in either the role's account or as a global
// (account-less) provider. Returns nil when no provider store is configured
// (preserves the static-config-only path) or when neither the store nor the
// IAM config file has the issuer (the existing STS-layer issuer→provider map
// handles that case during validation).
func (m *IAMManager) enforceProviderAccountScope(ctx context.Context, request *sts.AssumeRoleWithWebIdentityRequest) error {
	if m.oidcProviderStore == nil {
		return nil
	}
	roleAccount := utils.ParseRoleARN(request.RoleArn).AccountID
	issuer, err := extractIssuerFromJWT(request.WebIdentityToken)
	if err != nil {
		return nil // signature validation will reject, no need to fail twice
	}
	var static *OIDCProviderRecord
	for _, rec := range m.staticOIDCProviders {
		if normalizeIssuer(rec.URL) != normalizeIssuer(issuer) {
			continue
		}
		if rec.AccountID == "" || rec.AccountID == roleAccount {
			return nil
		}
		static = rec
	}
	// Look for a provider that is either global or scoped to the role's
	// account. Multiple providers may share an issuer (e.g. one global plus
	// one per tenant), and GetProviderByIssuer returns the first match
	// arbitrarily — using it here would falsely reject a valid request
	// whenever the wrong record happens to come back first.
	if _, err := m.oidcProviderStore.GetProviderByIssuerAndAccount(ctx, m.getFilerAddress(), issuer, roleAccount); err == nil {
		return nil
	}
	// No allowed match. Distinguish "issuer entirely unknown" (let the STS
	// layer reject with the existing not-registered error) from "issuer is
	// registered but only in a different account". The caller is not known
	// yet, so only the log names the accounts.
	other, err := m.oidcProviderStore.GetProviderByIssuer(ctx, m.getFilerAddress(), issuer)
	if err != nil {
		other = static
	}
	if other != nil {
		glog.V(1).Infof("OIDC provider for issuer %s is registered in account %s, not in account %s of role %s", issuer, other.AccountID, roleAccount, request.RoleArn)
		return fmt.Errorf("OIDC provider for issuer %s is not registered in the account of the role", issuer)
	}
	return nil
}

// extractIssuerFromJWT returns the iss claim of a JWT without verifying its
// signature. Safe here because the caller still goes through full signature
// + issuer validation in the STS service; this is purely for routing.
func extractIssuerFromJWT(token string) (string, error) {
	parser := new(jwt.Parser)
	parsed, _, err := parser.ParseUnverified(token, jwt.MapClaims{})
	if err != nil {
		return "", err
	}
	claims, ok := parsed.Claims.(jwt.MapClaims)
	if !ok {
		return "", fmt.Errorf("invalid claims")
	}
	iss, _ := claims["iss"].(string)
	if iss == "" {
		return "", fmt.Errorf("token has no iss claim")
	}
	return iss, nil
}

// capDurationByRole returns the session duration clamped to the role's
// MaxSessionDuration. An omitted DurationSeconds resolves to the configured
// default first, so the role bound caps defaults and explicit values alike.
// A nil request is only materialized when something tightened the default
// and the explicit value still passes the service's own input validation —
// everything else is left nil so the service resolves the default and its
// MaxSessionLength cap itself.
func capDurationByRole(requested *int64, roleMax, defaultSec, serviceMaxSec int64) *int64 {
	if requested != nil {
		d := *requested
		if roleMax > 0 && d > roleMax {
			d = roleMax
		}
		return &d
	}
	d := defaultSec
	if roleMax > 0 && d > roleMax {
		d = roleMax
	}
	if d > serviceMaxSec {
		d = serviceMaxSec
	}
	if d < 900 && roleMax > 0 {
		d = 900
	}
	if d >= defaultSec || d < 900 {
		return nil
	}
	return &d
}

func (m *IAMManager) defaultTokenDurationSeconds() int64 {
	if m.stsService == nil || m.stsService.Config == nil {
		return sts.DefaultTokenDuration
	}
	return int64(m.stsService.Config.TokenDuration.Duration / time.Second)
}

// maxSessionLengthSeconds mirrors validateSessionDurationSeconds so a
// materialized default stays inside the bound the service will enforce.
func (m *IAMManager) maxSessionLengthSeconds() int64 {
	maxSec := int64(sts.DefaultMaxSessionLength)
	if m.stsService != nil && m.stsService.Config != nil && m.stsService.Config.MaxSessionLength.Duration > 0 {
		if configured := int64(m.stsService.Config.MaxSessionLength.Duration / time.Second); configured >= 900 {
			maxSec = configured
		}
	}
	return maxSec
}

// AssumeRoleWithCredentials assumes a role using credentials (LDAP)
func (m *IAMManager) AssumeRoleWithCredentials(ctx context.Context, request *sts.AssumeRoleWithCredentialsRequest) (*sts.AssumeRoleResponse, error) {
	if !m.initialized {
		return nil, fmt.Errorf("IAM manager not initialized")
	}

	roleDef, err := m.requestedRole(ctx, request.RoleArn)
	if err != nil {
		return nil, fmt.Errorf("role not found: %s", utils.ExtractRoleNameFromArn(request.RoleArn))
	}
	request.RoleArn = m.RoleARN(request.RoleArn, roleDef)

	// Validate trust policy
	ctx = sts.WithRequestedSession(ctx, request.RoleSessionName, request.DurationSeconds)
	if err := m.validateTrustPolicyForCredentials(ctx, roleDef, request); err != nil {
		return nil, fmt.Errorf("trust policy validation failed: %w", err)
	}

	// Apply role-level MaxSessionDuration cap.
	request.DurationSeconds = capDurationByRole(request.DurationSeconds, roleDef.MaxSessionDuration, m.defaultTokenDurationSeconds(), m.maxSessionLengthSeconds())

	// Use STS service to assume the role
	request.RoleId = roleDef.RoleId
	return m.stsService.AssumeRoleWithCredentials(ctx, request)
}

// AssumeRoleForPrincipal issues a session of a role to a caller that a service of this
// server authenticated, such as a table catalog. STS checks the trust policy.
func (m *IAMManager) AssumeRoleForPrincipal(ctx context.Context, request *sts.AssumeRoleForPrincipalRequest) (*sts.AssumeRoleResponse, error) {
	if !m.initialized {
		return nil, fmt.Errorf("IAM manager not initialized")
	}
	roleName := utils.ExtractRoleNameFromArn(request.RoleArn)
	roleDef, err := m.roleStore.GetRole(ctx, m.getFilerAddress(), roleName)
	if err != nil {
		return nil, fmt.Errorf("resolve role %s: %w", roleName, err)
	}
	ctx = sts.WithRequestedSession(ctx, request.RoleSessionName, request.DurationSeconds)
	request.RoleId = roleDef.RoleId
	request.DurationSeconds = capDurationByRole(request.DurationSeconds, roleDef.MaxSessionDuration, m.defaultTokenDurationSeconds(), m.maxSessionLengthSeconds())
	return m.stsService.AssumeRoleForPrincipal(ctx, request)
}

// IsActionAllowed checks if a principal is allowed to perform an action on a resource
func (m *IAMManager) IsActionAllowed(ctx context.Context, request *ActionRequest) (bool, error) {
	if !m.initialized {
		return false, fmt.Errorf("IAM manager not initialized")
	}

	// Validate session token if present
	// We always try to validate with the internal STS service first if it's a SeaweedFS token.
	// This ensures that session policies embedded in the token are correctly extracted and enforced.
	var sessionInfo *sts.SessionInfo
	// sessionRole is the role of the session, the one that a session carrying a
	// role ID was checked against; its policies are the ones evaluated, so the
	// check and the evaluation see one definition even if the role is replaced
	// in between.
	var sessionRole *RoleDefinition
	if request.SessionToken != "" {
		if issued, oidc := m.tokenOrigin(ctx, request.SessionToken); issued || !oidc {
			var err error
			sessionInfo, err = m.validateSessionToken(ctx, request.SessionToken)
			if err != nil {
				return false, fmt.Errorf("invalid session: %w", err)
			}
			// Reject sessions whose JTI has been added to the revocation
			// blocklist. SessionId == JTI for STS-issued tokens; this lookup
			// is hot, so the store implementation must be O(1).
			if sessionInfo != nil && sessionInfo.SessionId != "" {
				revoked, rerr := m.IsSessionRevoked(ctx, sessionInfo.SessionId)
				if rerr != nil {
					return false, fmt.Errorf("revocation check failed: %w", rerr)
				}
				if revoked {
					return false, fmt.Errorf("session has been revoked")
				}
			}
			if sessionRole, err = m.checkSessionRoleBinding(ctx, sessionInfo); err != nil {
				return false, err
			}
		}
	}

	// Create evaluation context
	var err error
	sessionOwners := m.sessionOwners(sessionInfo, request.Principal, sessionRole)
	if sessionInfo == nil {
		if sessionOwners, err = m.SessionOwners(ctx, nil, request.Principal); err != nil {
			return false, err
		}
	}
	evalCtx := &policy.EvaluationContext{
		Principal:      request.Principal,
		Action:         request.Action,
		Resource:       request.Resource,
		RequestContext: request.RequestContext,
		OriginalGrants: request.OriginalGrants,
		SessionOwners:  sessionOwners,
	}

	// Ensure RequestContext exists and populate with principal info
	if evalCtx.RequestContext == nil {
		evalCtx.RequestContext = make(map[string]interface{})
	}
	// Add principal to context for policy matching
	// The PolicyEngine checks RequestContext["principal"] or RequestContext["aws:PrincipalArn"]
	evalCtx.RequestContext["principal"] = request.Principal
	evalCtx.RequestContext["aws:PrincipalArn"] = request.Principal // AWS standard key

	// Check if this is an admin request - bypass policy evaluation if so
	// This mirrors the logic in auth_signature_v4.go but applies it at authorization time
	isAdmin := false
	if request.RequestContext != nil {
		if val, ok := request.RequestContext["is_admin"].(bool); ok && val {
			isAdmin = true
		}
		// Print full request context for debugging
	}

	setPrincipalContext(evalCtx.RequestContext, request.Principal, sessionInfo)

	// Determine if there is a bucket policy to evaluate
	var bucketPolicyName string
	if strings.HasPrefix(request.Resource, "arn:aws:s3:::") {
		resourcePath := request.Resource[13:] // remove "arn:aws:s3:::"
		parts := strings.SplitN(resourcePath, "/", 2)
		if len(parts) > 0 && parts[0] != "" {
			bucketPolicyName = "bucket-policy:" + parts[0]
		}
	}

	var baseResult *policy.EvaluationResult
	// hasManagedSubject is true once we've resolved the principal to a registered
	// IAM user or role (or the caller has supplied PolicyNames directly). For a
	// managed subject, "no matching statement" must deny — the DefaultEffect=Allow
	// fallback is only meant for the unmanaged zero-config startup case.
	hasManagedSubject := false

	if isAdmin {
		// An admin needs no Allow, but a Deny in an attached policy still holds.
		if len(request.PolicyNames) > 0 {
			attached, err := m.policyEngine.Evaluate(ctx, "", evalCtx, request.PolicyNames, nil)
			if err != nil {
				return false, fmt.Errorf("policy evaluation failed: %w", err)
			}
			if hasExplicitDeny(attached.MatchingStatements) {
				return false, nil
			}
		}
		baseResult = &policy.EvaluationResult{Effect: policy.EffectAllow}
	} else {
		policies := request.PolicyNames
		// A session has the attached and the inline policies of its role as it was
		// read here, also if there are none. The principal does not always tell the
		// role: the name in it ends at the first slash.
		role := sessionRole
		if role != nil {
			policies = role.AttachedPolicies
		}
		if len(policies) > 0 || role != nil {
			hasManagedSubject = true
		}
		if len(policies) == 0 && role == nil {
			// Extract role name from principal ARN
			roleName := utils.ExtractRoleNameFromPrincipal(request.Principal)
			if sessionInfo != nil && utils.ExtractUserNameFromPrincipal(sessionInfo.RoleArn) != "" {
				// A session that a user assumed for itself has the user's name
				// where its principal has the role's. It has no policies but
				// those it carries.
				hasManagedSubject = true
			} else if roleName == "" {
				userName := utils.ExtractUserNameFromPrincipal(request.Principal)
				if userName == "" {
					return false, fmt.Errorf("could not extract role from principal: %s", request.Principal)
				}
				if m.userStore == nil {
					return false, fmt.Errorf("user store unavailable for principal: %s", request.Principal)
				}
				user, err := m.userStore.GetUser(ctx, userName)
				if err != nil || user == nil {
					return false, fmt.Errorf("user not found for principal: %s (user=%s)", request.Principal, userName)
				}
				hasManagedSubject = true
				policies = user.GetPolicyNames()
			} else {
				// Get role definition
				roleDef, err := m.roleStore.GetRole(ctx, m.getFilerAddress(), roleName)
				if err != nil {
					return false, fmt.Errorf("role not found: %s", roleName)
				}

				hasManagedSubject = true
				policies = roleDef.AttachedPolicies
				role = roleDef
			}
		} else if sessionInfo == nil {
			// The names of an OIDC token used as is can be those of a group.
			if role, err = m.roleOfPrincipal(ctx, request.Principal); err != nil {
				return false, err
			}
			// They take the place of what the attached policies allow, not of what those deny.
			if role != nil && len(role.AttachedPolicies) > 0 {
				attached, err := m.policyEngine.Evaluate(ctx, "", evalCtx, role.AttachedPolicies, nil)
				if err != nil {
					return false, fmt.Errorf("policy evaluation failed: %w", err)
				}
				if hasExplicitDeny(attached.MatchingStatements) {
					return false, nil
				}
			}
		}
		if bucketPolicyName != "" {
			// Enforce an upper bound on the number of policies to avoid excessive allocations
			if len(policies) >= maxPoliciesForEvaluation {
				return false, fmt.Errorf("too many policies for evaluation: %d >= %d", len(policies), maxPoliciesForEvaluation)
			}
			// Create a new slice to avoid modifying the original and append the bucket policy
			copied := make([]string, len(policies))
			copy(copied, policies)
			policies = append(copied, bucketPolicyName)
		}

		baseResult, err = m.policyEngine.Evaluate(ctx, "", evalCtx, policies, role.inlinePolicies())
		if err != nil {
			return false, fmt.Errorf("policy evaluation failed: %w", err)
		}
	}

	// Base policy must allow; if it doesn't, deny immediately (session policy can only further restrict)
	if baseResult.Effect != policy.EffectAllow {
		return false, nil
	}

	// Zero-config IAM uses DefaultEffect=Allow to preserve open-by-default behavior
	// for requests without any subject policies. Once we resolve the principal to
	// a registered IAM user or role (or the caller hands us policy names),
	// "no matching statement" must fall back to deny — otherwise a freshly
	// created user with zero policies would inherit full access.
	if hasManagedSubject && len(baseResult.MatchingStatements) == 0 {
		return false, nil
	}

	// If there's a session policy, it must also allow the action
	if sessionInfo != nil && sessionInfo.SessionPolicy != "" {
		sessionPolicy, err := sts.ParseSessionPolicy(sessionInfo.SessionPolicy)
		if err != nil {
			return false, err
		}
		sessionResult, err := m.policyEngine.EvaluatePolicyDocument(ctx, evalCtx, "session-policy", sessionPolicy, policy.EffectDeny)
		if err != nil {
			return false, fmt.Errorf("session policy evaluation failed: %w", err)
		}
		if sessionResult.Effect != policy.EffectAllow {
			// Session policy does not allow this action
			return false, nil
		}
	}

	return true, nil
}

// SessionOwners returns the ARNs of the role or the user that a request is made for.
// The principal of an OIDC token that is used as it is, without a session, is its role.
func (m *IAMManager) SessionOwners(ctx context.Context, session *sts.SessionInfo, principal string) ([]string, error) {
	// Claim-based sessions, and others without a role, do not depend on the role store.
	if len(m.sessionOwners(session, principal, nil)) == 0 {
		return nil, nil
	}
	rolePrincipal := principal
	if session != nil {
		rolePrincipal = session.RoleArn
	}
	role, err := m.roleOfPrincipal(ctx, rolePrincipal)
	if err != nil {
		return nil, err
	}
	return m.sessionOwners(session, principal, role), nil
}

// sessionOwners is SessionOwners for a request whose role was read already, nil if there
// is none. The ARN that a role is stored with can name any account, and is one of its names.
func (m *IAMManager) sessionOwners(session *sts.SessionInfo, principal string, role *RoleDefinition) []string {
	var owners []string
	if session == nil {
		owners = m.stsService.RoleARNs(principal)
	} else {
		owners = m.stsService.SessionOwners(session)
	}
	if len(owners) > 0 && role != nil && role.RoleArn != "" && !slices.Contains(owners, role.RoleArn) {
		owners = append(owners, role.RoleArn)
	}
	return owners
}

// setPrincipalContext fills the principal's identity keys (e.g. ${aws:username})
// into requestContext. sessionInfo is the principal's validated session, if any.
func setPrincipalContext(requestContext map[string]interface{}, principal string, sessionInfo *sts.SessionInfo) {
	arnInfo := utils.ParsePrincipalARN(principal)
	if arnInfo.RoleName != "" {
		// Many users share a role. The session knows the one it was issued to; for an
		// OIDC token used without a session, the gateway put its user in the context.
		// The session name in the ARN is the caller's choice.
		user, userID := "", ""
		if sessionInfo != nil {
			user, userID = sessionInfo.ExternalUserId, sessionInfo.ParentUser
			if sessionInfo.HasNameOfLocalUser {
				user = ""
			}
		} else if id, _ := requestContext["aws:userid"].(string); sts.IsParentUserID(id) {
			user, _ = requestContext["aws:username"].(string)
			userID = id
		}
		requestContext["aws:userid"] = cmp.Or(userID, user, arnInfo.RoleName)
		if user == "" && userID == "" && !strings.HasPrefix(principal, "arn:aws:sts::") {
			user = arnInfo.RoleName
			if idx := strings.LastIndex(principal, "/"); idx != -1 && idx < len(principal)-1 {
				user = principal[idx+1:]
			}
		}
		if user != "" {
			requestContext["aws:username"] = user
		} else {
			delete(requestContext, "aws:username")
		}
	} else if userName := utils.ExtractUserNameFromPrincipal(principal); userName != "" {
		requestContext["aws:username"] = userName
		requestContext["aws:userid"] = userName
	}
	variables := policy_engine.ExtractPrincipalVariables(principal)
	if account := variables["aws:PrincipalAccount"]; len(account) == 1 {
		requestContext["aws:PrincipalAccount"] = account[0]
	}
	if types := variables["aws:principaltype"]; len(types) == 1 {
		requestContext["aws:principaltype"] = types[0]
	} else {
		delete(requestContext, "aws:principaltype")
	}
}

// IsPrincipalActionExplicitlyDenied reports whether the action on the resource is
// explicitly denied for the principal by either the named policies or, for a
// chained STS caller, the inline session policy carried by sessionToken. Unlike
// IsActionAllowed it does not require an allow — the absence of a matching
// statement is not a denial. Used to enforce AWS deny-always-wins when the allow
// is granted elsewhere (e.g. a bucket policy, or a role trust policy for
// sts:AssumeRole). A session policy bounds those grants, so it must allow the
// action.
//
// A chained session that fails validation, has been revoked, or outlived its
// role yields an error so callers fail closed. Raw OIDC tokens are skipped here — they are validated on
// the JWT path, not by the STS service.
func (m *IAMManager) IsPrincipalActionExplicitlyDenied(ctx context.Context, principal, action, resource string, policyNames []string, sessionToken string, requestContext map[string]interface{}, originalGrants map[string][]string) (bool, error) {
	if !m.initialized {
		return false, fmt.Errorf("IAM manager not initialized")
	}

	// A chained STS caller's session restricts what it may do. Skip raw OIDC
	// tokens (validated on the JWT path); for our own session tokens, reject a
	// revoked session.
	var sessionInfo *sts.SessionInfo
	var role *RoleDefinition
	oidc := false
	if sessionToken != "" && m.stsService != nil {
		_, oidc = m.tokenOrigin(ctx, sessionToken)
	}
	if sessionToken != "" && m.stsService != nil && !oidc {
		var err error
		sessionInfo, err = m.validateSessionToken(ctx, sessionToken)
		if err != nil {
			return false, fmt.Errorf("session validation failed: %w", err)
		}
		if sessionInfo != nil && sessionInfo.SessionId != "" {
			revoked, rerr := m.IsSessionRevoked(ctx, sessionInfo.SessionId)
			if rerr != nil {
				return false, fmt.Errorf("revocation check failed: %w", rerr)
			}
			if revoked {
				return false, fmt.Errorf("session has been revoked")
			}
		}
		if role, err = m.checkSessionRoleBinding(ctx, sessionInfo); err != nil {
			return false, err
		}
	} else {
		// An OIDC token used as is has its role as the principal, and the
		// caller knows none of the role's policies, only those of a group.
		var err error
		if role, err = m.roleOfPrincipal(ctx, principal); err != nil {
			return false, err
		}
	}
	// A session from a web identity does not carry the names of these.
	if role != nil {
		policyNames = slices.Concat(policyNames, role.AttachedPolicies)
	}

	if requestContext == nil {
		requestContext = make(map[string]interface{})
	}
	requestContext["principal"] = principal
	requestContext["aws:PrincipalArn"] = principal
	setPrincipalContext(requestContext, principal, sessionInfo)

	evalCtx := &policy.EvaluationContext{
		Principal:      principal,
		Action:         action,
		Resource:       resource,
		RequestContext: requestContext,
		OriginalGrants: originalGrants,
		SessionOwners:  m.sessionOwners(sessionInfo, principal, role),
	}

	// Base policies: the caller's attached identity policies, or for a chained
	// caller the assumed role's attached and inline policies.
	if inline := role.inlinePolicies(); len(policyNames) > 0 || len(inline) > 0 {
		result, err := m.policyEngine.Evaluate(ctx, "", evalCtx, policyNames, inline)
		if err != nil {
			return false, fmt.Errorf("policy evaluation failed: %w", err)
		}
		if hasExplicitDeny(result.MatchingStatements) {
			return true, nil
		}
	}

	// The session's inline policy must allow the action.
	if sessionInfo != nil && sessionInfo.SessionPolicy != "" {
		sessionPolicy, err := sts.ParseSessionPolicy(sessionInfo.SessionPolicy)
		if err != nil {
			return false, err
		}
		result, err := m.policyEngine.EvaluatePolicyDocument(ctx, evalCtx, "session-policy", sessionPolicy, policy.EffectDeny)
		if err != nil {
			return false, fmt.Errorf("session policy evaluation failed: %w", err)
		}
		if hasExplicitDeny(result.MatchingStatements) {
			return true, nil
		}
		if statedOnly, _ := ctx.Value(statedDenyOnlyKey{}).(bool); !statedOnly && result.Effect != policy.EffectAllow {
			return true, nil
		}
	}
	return false, nil
}

type statedDenyOnlyKey struct{}

// WithStatedDenyOnly makes IsPrincipalActionExplicitlyDenied go by Deny
// statements alone: a session policy that leaves the action out does not count.
func WithStatedDenyOnly(ctx context.Context) context.Context {
	return context.WithValue(ctx, statedDenyOnlyKey{}, true)
}

// hasExplicitDeny reports whether any matched statement is a Deny.
func hasExplicitDeny(matches []policy.StatementMatch) bool {
	for _, stmt := range matches {
		if stmt.Effect == policy.EffectDeny {
			return true
		}
	}
	return false
}

// ValidateTrustPolicy validates if a principal can assume a role (for testing)
func (m *IAMManager) ValidateTrustPolicy(ctx context.Context, roleArn, provider, userID string) bool {
	roleName := utils.ExtractRoleNameFromArn(roleArn)
	roleDef, err := m.roleStore.GetRole(ctx, m.getFilerAddress(), roleName)
	if err != nil {
		return false
	}

	// Simple validation based on provider in trust policy
	if roleDef.TrustPolicy != nil {
		for _, statement := range roleDef.TrustPolicy.Statement {
			if statement.Effect == "Allow" {
				if principal, ok := statement.Principal.(map[string]interface{}); ok {
					if federated, ok := principal["Federated"].(string); ok {
						// For OIDC, check against issuer URL
						if provider == "oidc" && federated == "test-oidc" {
							return true
						}
						// For LDAP, check against test-ldap
						if provider == "ldap" && federated == "test-ldap" {
							return true
						}
						// Also check for wildcard
						if federated == "*" {
							return true
						}
					}
				}
			}
		}
	}

	return false
}

// validateTrustPolicyForWebIdentity validates trust policy for OIDC assumption.
// roleArn is the ARN that the request names the role by.
func (m *IAMManager) validateTrustPolicyForWebIdentity(ctx context.Context, roleDef *RoleDefinition, roleArn, webIdentityToken string, durationSeconds *int64) error {
	if roleDef.TrustPolicy == nil {
		return fmt.Errorf("role has no trust policy")
	}

	// Create evaluation context for trust policy validation
	requestContext := sts.TrustRequest(ctx)
	var providerNames []string

	// Try to parse as JWT first, fallback to mock token handling
	tokenClaims, err := parseJWTTokenForTrustPolicy(webIdentityToken)
	if err != nil {
		// If JWT parsing fails, this might be a mock token (like "valid-oidc-token")
		// For mock tokens, we'll use default values that match the trust policy expectations
		requestContext["aws:FederatedProvider"] = "test-oidc"
		requestContext["oidc:iss"] = "test-oidc"
		// This ensures aws:userid key is populated even for mock tokens if needed
		requestContext["aws:userid"] = "mock-user"
		requestContext["oidc:sub"] = "mock-user"
	} else {
		// Add standard context values from JWT claims that trust policies might check
		// See: https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_iam-condition-keys.html#condition-keys-web-identity-federation

		// The issuer is the federated provider for OIDC
		if iss, ok := tokenClaims["iss"].(string); ok {
			// Default to issuer URL
			requestContext["aws:FederatedProvider"] = iss
			requestContext["oidc:iss"] = iss
			providerNames = m.webIdentityProviderNames(iss, utils.ParseRoleARN(roleArn).AccountID)

			// Try to resolve provider name from issuer for better policy matching
			// This allows policies to reference the provider name (e.g. "keycloak") instead of the full issuer URL
			if m.stsService != nil {
				for name, provider := range m.stsService.GetProviders() {
					if oidcProvider, ok := provider.(interface{ GetIssuer() string }); ok {
						confIssuer := oidcProvider.GetIssuer()

						if confIssuer == iss {
							requestContext["aws:FederatedProvider"] = name
							break
						}
					}
				}
			}
		}

		if sub, ok := tokenClaims["sub"].(string); ok {
			requestContext["oidc:sub"] = sub
			// Map subject to aws:userid as well for compatibility
			requestContext["aws:userid"] = sub
		}
		// Custom claims can be prefixed if needed, but for "be 100% compatible with AWS",
		// we should rely on standard OIDC claims.

		// Add all other claims with oidc: prefix to support custom claims in trust policies
		// This enables checking claims like "oidc:roles", "oidc:groups", "oidc:email", etc.
		for k, v := range tokenClaims {
			// Skip claims we've already handled explicitly or shouldn't expose
			if k == "iss" || k == "sub" {
				continue
			}

			// Add with oidc: prefix
			requestContext["oidc:"+k] = v
		}
		addIssuerConditionKeys(requestContext, tokenClaims)
	}

	if durationSeconds != nil && !sts.RequestedSession(ctx) {
		requestContext["sts:DurationSeconds"] = *durationSeconds
	}

	// Create evaluation context for trust policy
	evalCtx := &policy.EvaluationContext{
		Principal:          "web-identity-user", // Placeholder principal for trust policy evaluation
		Action:             "sts:AssumeRoleWithWebIdentity",
		Resource:           roleDef.RoleArn,
		RequestContext:     requestContext,
		FederatedProviders: providerNames,
	}

	// Evaluate the trust policy directly
	if !m.evaluateTrustPolicy(roleDef.TrustPolicy, evalCtx) {
		return fmt.Errorf("trust policy denies web identity assumption")
	}

	return nil
}

// validateTrustPolicyForCredentials validates trust policy for credential assumption
func (m *IAMManager) validateTrustPolicyForCredentials(ctx context.Context, roleDef *RoleDefinition, request *sts.AssumeRoleWithCredentialsRequest) error {
	if roleDef.TrustPolicy == nil {
		return fmt.Errorf("role has no trust policy")
	}

	requestContext := sts.TrustRequest(ctx)
	requestContext["aws:FederatedProvider"] = request.ProviderName
	if request.RoleSessionName != "" {
		requestContext["sts:RoleSessionName"] = request.RoleSessionName
	}
	if request.DurationSeconds != nil {
		requestContext["sts:DurationSeconds"] = *request.DurationSeconds
	}
	evalCtx := &policy.EvaluationContext{
		Principal:      request.Username,
		Action:         sts.ActionAssumeRoleWithCredentials,
		Resource:       roleDef.RoleArn,
		RequestContext: requestContext,
	}
	result, err := m.policyEngine.EvaluateTrustPolicy(ctx, roleDef.TrustPolicy, evalCtx)
	if err != nil {
		return fmt.Errorf("trust policy evaluation failed: %w", err)
	}
	for _, match := range result.MatchingStatements {
		if match.Effect == policy.EffectDeny {
			return fmt.Errorf("trust policy denies credential assumption for provider: %s", request.ProviderName)
		}
	}

	// Check if trust policy allows credential assumption for the specific provider
	for _, statement := range roleDef.TrustPolicy.Statement {
		if statement.Effect == "Allow" {
			for _, action := range statement.Action {
				if strings.EqualFold(action, sts.ActionAssumeRoleWithCredentials) {
					if principal, ok := statement.Principal.(map[string]interface{}); ok {
						if federated, ok := principal["Federated"].(string); ok {
							if federated == request.ProviderName && m.evaluateTrustPolicy(&policy.PolicyDocument{Statement: []policy.Statement{statement}}, evalCtx) {
								return nil // Allow
							}
						}
					}
				}
			}
		}
	}

	return fmt.Errorf("trust policy does not allow credential assumption for provider: %s", request.ProviderName)
}

// Helper functions

// ExpireSessionForTesting manually expires a session for testing purposes
func (m *IAMManager) ExpireSessionForTesting(ctx context.Context, sessionToken string) error {
	if !m.initialized {
		return fmt.Errorf("IAM manager not initialized")
	}

	return m.stsService.ExpireSessionForTesting(ctx, sessionToken)
}

// GetPoliciesForUser returns the policy names attached to an IAM user.
// Returns an error if the user store is not configured or the lookup fails,
// so callers can fail closed on policy-resolution failures.
func (m *IAMManager) GetPoliciesForUser(ctx context.Context, username string) ([]string, error) {
	if m.userStore == nil {
		return nil, fmt.Errorf("user store not configured")
	}
	user, err := m.userStore.GetUser(ctx, username)
	if err != nil {
		return nil, fmt.Errorf("failed to look up user %q: %w", username, err)
	}
	if user == nil {
		return nil, nil
	}
	return user.PolicyNames, nil
}

// GetSTSService returns the STS service instance
func (m *IAMManager) GetSTSService() *sts.STSService {
	return m.stsService
}

// SetFilerClient assigns the filers that a filer policy store is read from. It is for
// the startup, before requests are authorized.
func (m *IAMManager) SetFilerClient(client policy.WithFilerClientFunc) {
	m.policyEngine.SetFilerClient(client)
}

// DefaultAllow returns whether the default effect is Allow
func (m *IAMManager) DefaultAllow() bool {
	if !m.initialized || m.policyEngine == nil {
		return true // Default to true if not initialized
	}
	return m.policyEngine.DefaultAllow()
}

// parseJWTTokenForTrustPolicy parses a JWT token to extract claims for trust policy evaluation
func parseJWTTokenForTrustPolicy(tokenString string) (map[string]interface{}, error) {
	// Simple JWT parsing without verification (for trust policy context only)
	// In production, this should use proper JWT parsing with signature verification
	parts := strings.Split(tokenString, ".")
	if len(parts) != 3 {
		return nil, fmt.Errorf("invalid JWT format")
	}

	// Decode the payload (second part)
	payload := parts[1]
	// Add padding if needed
	for len(payload)%4 != 0 {
		payload += "="
	}

	decoded, err := base64.URLEncoding.DecodeString(payload)
	if err != nil {
		return nil, fmt.Errorf("failed to decode JWT payload: %w", err)
	}

	var claims map[string]interface{}
	decoder := json.NewDecoder(bytes.NewReader(decoded))
	decoder.UseNumber()
	if err := decoder.Decode(&claims); err != nil {
		return nil, fmt.Errorf("failed to unmarshal JWT claims: %w", err)
	}
	// As the policies of a role and of a bucket see them.
	for name, claim := range claims {
		claims[name] = oidc.ClaimAttribute(claim)
	}

	return claims, nil
}

// evaluateTrustPolicy evaluates a trust policy against the evaluation context
// Now delegates to PolicyEngine for unified policy evaluation
func (m *IAMManager) evaluateTrustPolicy(trustPolicy *policy.PolicyDocument, evalCtx *policy.EvaluationContext) bool {
	if trustPolicy == nil {
		return false
	}

	// Use the PolicyEngine to evaluate the trust policy
	// The PolicyEngine now handles Principal, Action, Resource, and Condition matching
	result, err := m.policyEngine.EvaluateTrustPolicy(context.Background(), trustPolicy, evalCtx)
	if err != nil {
		return false
	}

	return result.Effect == policy.EffectAllow
}

// evaluateTrustPolicyConditions and evaluatePrincipalValue have been removed
// Trust policy evaluation is now handled entirely by PolicyEngine.EvaluateTrustPolicy()

// isOIDCToken checks if a token is an OIDC JWT token (vs STS session token)
func isOIDCToken(token string) bool {
	// JWT tokens have three parts separated by dots and start with base64-encoded JSON
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return false
	}

	// JWT tokens typically start with "eyJ" (base64 encoded JSON starting with "{")
	if !strings.HasPrefix(token, "eyJ") {
		return false
	}

	parsed, _, err := new(jwt.Parser).ParseUnverified(token, jwt.MapClaims{})
	if err != nil {
		return false
	}

	claims, ok := parsed.Claims.(jwt.MapClaims)
	if !ok {
		return false
	}

	if typ, ok := claims["typ"].(string); ok && typ == sts.TokenTypeSession {
		return false
	}
	if typ, ok := claims[sts.JWTClaimTokenType].(string); ok && typ == sts.TokenTypeSession {
		return false
	}

	return true
}

// TrustPolicyValidator interface implementation
// These methods allow the IAMManager to serve as the trust policy validator for the STS service

// ValidateTrustPolicyForWebIdentity implements the TrustPolicyValidator interface
func (m *IAMManager) ValidateTrustPolicyForWebIdentity(ctx context.Context, roleArn string, webIdentityToken string, durationSeconds *int64) error {
	if !m.initialized {
		return fmt.Errorf("IAM manager not initialized")
	}

	// Extract role name from ARN
	roleName := utils.ExtractRoleNameFromArn(roleArn)

	// Get role definition
	roleDef, err := m.roleStore.GetRole(ctx, m.getFilerAddress(), roleName)
	if err != nil {
		return webIdentityRoleError(roleName, err)
	}

	// Use existing trust policy validation logic
	return m.validateTrustPolicyForWebIdentity(ctx, roleDef, roleArn, webIdentityToken, durationSeconds)
}

// ValidateTrustPolicyForCredentials implements the TrustPolicyValidator interface
func (m *IAMManager) ValidateTrustPolicyForCredentials(ctx context.Context, roleArn string, identity *providers.ExternalIdentity) error {
	if !m.initialized {
		return fmt.Errorf("IAM manager not initialized")
	}

	// Extract role name from ARN
	roleName := utils.ExtractRoleNameFromArn(roleArn)

	// Get role definition
	roleDef, err := m.roleStore.GetRole(ctx, m.getFilerAddress(), roleName)
	if err != nil {
		return fmt.Errorf("role not found: %s", roleName)
	}

	// For credentials, we need to create a mock request to reuse existing validation
	// This is a bit of a hack, but it allows us to reuse the existing logic
	mockRequest := &sts.AssumeRoleWithCredentialsRequest{
		ProviderName: identity.Provider, // Use the provider name from the identity
	}

	// Use existing trust policy validation logic
	return m.validateTrustPolicyForCredentials(ctx, roleDef, mockRequest)
}

// PrepareOIDCProviderRecord builds and validates the record that
// CreateOpenIDConnectProvider stores for an issuer, deriving its ARN from the
// account ID and issuer URL.
func PrepareOIDCProviderRecord(accountID, issuerURL string, clientIDs, thumbprints []string) (*OIDCProviderRecord, error) {
	arn, err := DeriveOIDCProviderARN(accountID, issuerURL)
	if err != nil {
		return nil, err
	}
	rec := &OIDCProviderRecord{
		AccountID:   accountID,
		ARN:         arn,
		URL:         issuerURL,
		ClientIDs:   append([]string(nil), clientIDs...),
		Thumbprints: append([]string(nil), thumbprints...),
	}
	if err := validateOIDCProviderRecord(rec); err != nil {
		return nil, err
	}
	return rec, nil
}
