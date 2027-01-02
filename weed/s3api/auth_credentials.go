package s3api

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/kms"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3bucket"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/wildcard"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"google.golang.org/protobuf/reflect/protoreflect"

	// Import KMS providers to register them
	_ "github.com/seaweedfs/seaweedfs/weed/kms/aws"
	_ "github.com/seaweedfs/seaweedfs/weed/kms/gcp"
	_ "github.com/seaweedfs/seaweedfs/weed/kms/local"
	_ "github.com/seaweedfs/seaweedfs/weed/kms/openbao"
	"google.golang.org/grpc"
)

type Action string

type Iam interface {
	Check(f http.HandlerFunc, actions ...Action) http.HandlerFunc
}

type IdentityAccessManagement struct {
	m sync.RWMutex

	identities        []*Identity
	accessKeyIdent    map[string]*Identity
	nameToIdentity    map[string]*Identity // O(1) lookup by identity name
	policies          map[string]*iam_pb.Policy
	groups            map[string]*iam_pb.Group // group name -> group
	userGroups        map[string][]string      // user name -> group names (reverse index)
	accounts          map[string]*Account
	emailAccount      map[string]*Account
	hashes            map[string]*sync.Pool
	hashCounters      map[string]*int32
	identityAnonymous *Identity
	domain            string
	externalHost      string // pre-computed host tried first during S3 signature verification (from ExternalUrl)
	region            string // the only region an s3 signature may be scoped to; empty accepts any
	isAuthEnabled     bool
	// storeUnread is set until the credential store was read once: it may have
	// identities that are not known here.
	storeUnread atomic.Bool
	// unreadableFiles are the identity files that the configuration in use lacks. Guarded by reloadMu.
	unreadableFiles   []string
	credentialManager *credential.CredentialManager
	filerClient       *wdclient.FilerClient
	grpcDialOption    grpc.DialOption

	// IAM Integration for advanced features
	iamIntegration IAMIntegration

	// selfServiceRequiresGrant makes the self-service IAM actions (an
	// identity's own access keys, GetUser on itself) need an iam:<Action>
	// grant like every other IAM action. Off by default.
	selfServiceRequiresGrant bool

	// allowedOrigins are the origins, other than the gateway's own, whose pages
	// may use the client certificate of a visitor.
	allowedOrigins []string

	// Serializes resyncs of the policy set into the advanced IAM manager so that
	// concurrent policy updates can't apply stale views out of order. See
	// resyncIAMManagerPolicies.
	iamManagerSyncMu sync.Mutex

	// Bucket policy engine for evaluating bucket policies
	policyEngine *BucketPolicyEngine

	// primeBucketForIAM loads a bucket's config (and with it the advanced-IAM
	// bucket-policy mirror backfill) before an IAM authorization that will
	// evaluate that mirror. Set by NewS3ApiServer; nil in tests.
	primeBucketForIAM func(bucket string) s3err.ErrorCode

	// objectEntryForPolicy returns the extended attributes of the object a
	// request names, for bucket policy conditions on its existing tags: none
	// if there is no such object, false if they could not be read. Set by
	// NewS3ApiServer; nil in tests.
	objectEntryForPolicy func(r *http.Request, bucket, object string) (map[string][]byte, bool)

	// bucketMissing reports whether a bucket is known NOT to exist; a failed
	// lookup is not "missing". Used only by refineDenialForBucketName. Set by
	// NewS3ApiServer; nil in tests, which keeps every denial 403.
	bucketMissing func(bucket string) bool

	// vendedRecordLive checks that the table or view a vended session was
	// issued for is still there. Set by NewS3ApiServer; as long as it is nil,
	// these sessions are refused.
	vendedRecordLive func(ctx context.Context, boundRecord string) s3err.ErrorCode

	// Cached policy engine for IAM policy fallback evaluation.
	// Keyed by policy name, kept in sync by PutPolicy/DeletePolicy.
	iamPolicyEngine *policy_engine.PolicyEngine

	// trustedProxies is applied to every (re)built iamPolicyEngine so that
	// aws:SourceIp resolution honors the configured allowlist across rebuilds.
	trustedProxies *policy_engine.TrustedProxies

	// background polling
	stopChan     chan struct{}
	shutdownOnce sync.Once

	// useStaticConfig indicates if the configuration was loaded from a static file
	useStaticConfig bool

	// staticIdentityNames tracks identity names loaded from the static config file
	// These identities are immutable and cannot be updated by dynamic configuration
	staticIdentityNames map[string]bool

	// fileIdentityNames tracks the identity names the current static config file
	// declares, as opposed to staticIdentityNames, which also carries identities
	// added outside the file (the AWS environment credentials). A reload reads the
	// file as the full set of its own identities, so this is the set it may revoke
	fileIdentityNames map[string]bool

	// staticPolicies are the policies of the config files, by name. policies has
	// them too, in place of stored ones of the same name. They combine those of
	// the -config file, which a reload replaces, and of the -iam.config file. The
	// maps are replaced, never changed.
	staticPolicies    map[string]*iam_pb.Policy
	filePolicies      map[string]*iam_pb.Policy
	iamConfigPolicies map[string]*iam_pb.Policy

	// sharedConfigFile is set when -config and -iam.config are the same file
	sharedConfigFile bool

	// shadowedPolicyNames are the stored policies reported as unused, because a
	// config file has their name
	shadowedPolicyNames map[string]bool

	// reloadCh coalesces failed-reload retries handled by reloadRetryLoop
	reloadCh chan struct{}

	// reloadMu serializes configuration loads and pushes end-to-end (store
	// snapshot through commit) so an older snapshot cannot overwrite a newer
	// one, nor undo a push that arrived after the store was read
	reloadMu reloadLock

	// inFlight tracks the authorized requests being served, so a change that
	// revokes their access aborts them.
	inFlight *inFlightRequests
}

type Identity struct {
	Name                 string
	Account              *Account
	Credentials          []*Credential
	Actions              []Action
	adminWithheld        bool // a stored Admin action is left out of Actions
	permissionBoundary   []Action
	serviceAccountParent *Identity
	PolicyNames          []string               // Attached IAM policy names
	PrincipalArn         string                 // ARN for IAM authorization (e.g., "arn:aws:iam::account-id:user/username")
	Disabled             bool                   // User status: false = enabled (default), true = disabled
	Claims               map[string]interface{} // JWT claims, or the tags of an IAM user, for policy evaluation
	IsStatic             bool                   // Whether identity was loaded from static config (immutable)
	IdentityClaim        string                 // Authoritative OIDC identity claim for audit logging (preferred_username/email/sub); empty for non-federated sessions
	Certificates         []*iam_pb.CertificateMatch
	formerOwnerID        string // what earlier versions recorded as the owner for an OIDC bearer token: its bare subject

	// The user of a session that has a user instead of a role, and the access key it was requested with.
	sessionUser *Identity
	sessionKey  string

	// The user that a table catalog handed this session out to.
	vendedTo *Identity
}

const principalTagPrefix = "aws:PrincipalTag/"

// userTagClaims returns the tags of an IAM user as claims, the way a web
// identity session has its tags.
func userTagClaims(tags []*iam_pb.UserTag) map[string]interface{} {
	if len(tags) == 0 {
		return nil
	}
	claims := make(map[string]interface{}, len(tags))
	for _, tag := range tags {
		claims[principalTagPrefix+tag.Key] = tag.Value
	}
	return claims
}

// principalTags returns a copy of the claims that are tags of the principal.
func principalTags(claims map[string]interface{}) map[string]interface{} {
	tags := make(map[string]interface{})
	for key, value := range claims {
		if strings.HasPrefix(key, principalTagPrefix) {
			tags[key] = value
		}
	}
	return tags
}

// policyUser returns the aws:username and the aws:userid of a session or of an OIDC token,
// which authentication put in the claims. Other identities have none there.
func (identity *Identity) policyUser() (name, id string) {
	name, _ = identity.Claims["aws:username"].(string)
	id, _ = identity.Claims["aws:userid"].(string)
	return name, id
}

// identityForServiceAccount returns the parent with the key of the service account only. Without
// actions of its own, the service account has all rights of the parent.
func identityForServiceAccount(parent *Identity, sa *iam_pb.ServiceAccount, credential *Credential) *Identity {
	identity := *parent
	identity.Credentials = []*Credential{credential}
	identity.serviceAccountParent = parent
	identity.permissionBoundary = make([]Action, 0, len(sa.Actions))
	for _, action := range sa.Actions {
		identity.permissionBoundary = append(identity.permissionBoundary, Action(action))
	}
	return &identity
}

// recheckAdminActionsLocked leaves out the Admin action of identities it stands
// for policies of which allow s3:* under a condition only, so that the policies
// decide, and puts it back once that is over. Call it with iam.m held once
// policies, groups or identities changed. Requests use identities without the
// lock, so a changed one is a copy.
func (iam *IdentityAccessManagement) recheckAdminActionsLocked() {
	changed := make(map[*Identity]*Identity)
	for i, identity := range iam.identities {
		hasAdmin := slices.Contains(identity.Actions, s3_constants.ACTION_ADMIN)
		if identity.IsStatic || !hasAdmin && !identity.adminWithheld {
			continue
		}
		_, conditional := adminFromPolicies(identity.Name, iam.attachedPolicyNamesLocked(identity), iam.policies)
		if conditional != hasAdmin {
			continue
		}
		updated := *identity
		updated.adminWithheld = conditional
		updated.Actions = slices.Clone(identity.Actions)
		if conditional {
			updated.Actions = slices.DeleteFunc(updated.Actions, func(action Action) bool {
				return action == s3_constants.ACTION_ADMIN
			})
		} else {
			updated.Actions = append(updated.Actions, s3_constants.ACTION_ADMIN)
		}
		changed[identity] = &updated
		iam.identities[i] = &updated
		if iam.nameToIdentity[identity.Name] == identity {
			iam.nameToIdentity[identity.Name] = &updated
		}
		if iam.identityAnonymous == identity {
			iam.identityAnonymous = &updated
		}
	}
	if len(changed) == 0 {
		return
	}
	for accessKey, identity := range iam.accessKeyIdent {
		if updated := changed[identity]; updated != nil {
			iam.accessKeyIdent[accessKey] = updated
		} else if parent := changed[identity.serviceAccountParent]; parent != nil {
			account := *identity
			account.Actions = parent.Actions
			account.serviceAccountParent = parent
			iam.accessKeyIdent[accessKey] = &account
		}
	}
}

// serviceAccountUser returns the user of the service account whose key signed the request, or
// requested the session that did. It is "" for other callers.
func (iam *IdentityAccessManagement) serviceAccountUser(identity *Identity) string {
	if identity.sessionKey != "" {
		iam.m.RLock()
		identity = iam.accessKeyIdent[identity.sessionKey]
		iam.m.RUnlock()
	}
	if identity == nil || identity.serviceAccountParent == nil {
		return ""
	}
	return identity.serviceAccountParent.Name
}

func (identity *Identity) belongsTo(parent *Identity) bool {
	return identity == parent || identity != nil && identity.serviceAccountParent == parent
}

// Account represents a system user, a system user can
// configure multiple IAM-Users, IAM-Users can configure
// permissions respectively, and each IAM-User can
// configure multiple security credentials
type Account struct {
	//Name is also used to display the "DisplayName" as the owner of the bucket or object
	DisplayName  string
	EmailAddress string

	//Id is used to identify an Account when granting cross-account access(ACLs) to buckets and objects
	Id string

	// declared marks an account from a top-level accounts list or a predefined
	// default. An account registered from an identity's inline block is not
	// declared, and the identity stays authoritative for its metadata.
	declared bool
}

// Default account ID for all automated SeaweedFS accounts and fallback
const defaultAccountID = "000000000000"

// Predefined Accounts
var (
	// AccountAdmin is used as the default account for IAM-Credentials access without Account configured
	AccountAdmin = Account{
		DisplayName:  "admin",
		EmailAddress: "admin@example.com",
		Id:           s3_constants.AccountAdminId,
		declared:     true,
	}

	// AccountAnonymous is used to represent the account for anonymous access
	AccountAnonymous = Account{
		DisplayName:  "anonymous",
		EmailAddress: "anonymous@example.com",
		Id:           s3_constants.AccountAnonymousId,
		declared:     true,
	}
)

// accountForUnscopedIdentity gives an identity with no configured account a
// distinct account id from its name, so account-less identities are not all
// collapsed into the shared admin account for ownership/ACL checks.
func accountForUnscopedIdentity(name string) *Account {
	if name == "" || name == AccountAdmin.Id {
		return &AccountAdmin
	}
	return &Account{
		Id:          name,
		DisplayName: name,
	}
}

// indexAccountEmail points an email at its account unless a different account
// already claims it, so an inline block cannot take over a declared account's
// email.
func indexAccountEmail(emailAccount map[string]*Account, account *Account) {
	if account.EmailAddress == "" {
		return
	}
	if claimed, taken := emailAccount[account.EmailAddress]; taken && claimed.Id != account.Id {
		return
	}
	emailAccount[account.EmailAddress] = account
}

// resolveIdentityAccount returns the account an identity owns resources under,
// registering it in accounts when it is not already known so the id resolves
// through GetAccountNameById. Credential stores persist an account inline on the
// identity and never emit a top-level accounts list, so an id missing from
// accounts means undeclared, not invalid: falling back to the admin account
// would give every such identity the same owner id.
//
// An undeclared account is only described by the identity carrying it, so its
// metadata is refreshed from every load — the merge path starts from the live
// cache, and a user whose email changed would otherwise keep the old one
// indexed. A declared account outranks the inline block and is left alone.
func resolveIdentityAccount(ident *iam_pb.Identity, accounts map[string]*Account, emailAccount map[string]*Account) *Account {
	if ident.Account == nil || ident.Account.Id == "" {
		synthesized := accountForUnscopedIdentity(ident.Name)
		if existing, ok := accounts[synthesized.Id]; ok {
			return existing
		}
		accounts[synthesized.Id] = synthesized
		return synthesized
	}

	account := &Account{
		Id:           ident.Account.Id,
		DisplayName:  ident.Account.DisplayName,
		EmailAddress: ident.Account.EmailAddress,
	}

	existing, ok := accounts[account.Id]
	if ok {
		if existing.declared {
			return existing
		}
		if existing.DisplayName == account.DisplayName && existing.EmailAddress == account.EmailAddress {
			// an email this account lost to another one is claimable once freed
			indexAccountEmail(emailAccount, existing)
			return existing
		}
		glog.V(3).Infof("refreshing account %s from identity %s", account.Id, ident.Name)
		// drop the email this account itself indexed; another account's claim stands
		if claimed, indexed := emailAccount[existing.EmailAddress]; indexed && claimed.Id == existing.Id {
			delete(emailAccount, existing.EmailAddress)
		}
	} else {
		glog.V(3).Infof("registering account %s from identity %s", account.Id, ident.Name)
	}

	accounts[account.Id] = account
	indexAccountEmail(emailAccount, account)
	return account
}

type Credential struct {
	AccessKey  string
	SecretKey  string
	Status     string // Access key status: "Active" or "Inactive" (empty treated as "Active")
	Expiration int64  // Unix timestamp when credential expires (0 = no expiration)
}

// isCredentialExpired checks if a credential has expired
func (c *Credential) isCredentialExpired() bool {
	return c.Expiration > 0 && c.Expiration < time.Now().Unix()
}

// NewIdentityAccessManagement creates a new IAM manager
func NewIdentityAccessManagement(option *S3ApiServerOption, filerClient *wdclient.FilerClient) *IdentityAccessManagement {
	return NewIdentityAccessManagementWithStore(option, filerClient, "")
}

// SetFilerClient updates the filer client and its associated credential store
func (iam *IdentityAccessManagement) SetFilerClient(filerClient *wdclient.FilerClient) {
	iam.m.Lock()
	iam.filerClient = filerClient
	iam.m.Unlock()

	if iam.credentialManager == nil || filerClient == nil {
		return
	}

	// Update credential store to use FilerClient's current filer for HA
	if store := iam.credentialManager.GetStore(); store != nil {
		if filerFuncSetter, ok := store.(interface {
			SetFilerAddressFunc(func() pb.ServerAddress, grpc.DialOption)
		}); ok {
			filerFuncSetter.SetFilerAddressFunc(filerClient.GetCurrentFiler, iam.grpcDialOption)
		}
	}
}

// parseExternalUrlToHost parses an external URL and returns the host string
// to use for S3 signature verification. It applies the same default port
// stripping rules as the AWS SDK: port 80 is stripped for HTTP, port 443
// is stripped for HTTPS, all other ports are preserved.
// Returns empty string for empty input.
func parseExternalUrlToHost(externalUrl string) (string, error) {
	if externalUrl == "" {
		return "", nil
	}
	u, err := url.Parse(externalUrl)
	if err != nil {
		return "", fmt.Errorf("invalid external URL: parse failed")
	}
	if u.Host == "" {
		return "", fmt.Errorf("invalid external URL: missing host")
	}
	host, port, err := net.SplitHostPort(u.Host)
	if err != nil {
		// No port in the URL. For IPv6, strip brackets to match AWS SDK.
		if strings.Contains(u.Host, ":") {
			return strings.Trim(u.Host, "[]"), nil
		}
		return u.Host, nil
	}
	// Strip default ports to match AWS SDK SanitizeHostForHeader behavior
	if (port == "80" && strings.EqualFold(u.Scheme, "http")) ||
		(port == "443" && strings.EqualFold(u.Scheme, "https")) {
		return host, nil
	}
	return net.JoinHostPort(host, port), nil
}

func NewIdentityAccessManagementWithStore(option *S3ApiServerOption, filerClient *wdclient.FilerClient, explicitStore string) *IdentityAccessManagement {
	var externalHost string
	if option.ExternalUrl != "" {
		var err error
		externalHost, err = parseExternalUrlToHost(option.ExternalUrl)
		if err != nil {
			glog.Fatalf("failed to parse s3.externalUrl: %v", err)
		}
		glog.V(0).Infof("S3 signature verification will try external host %q (from %q) first", externalHost, option.ExternalUrl)
	}

	iam := &IdentityAccessManagement{
		domain:       option.DomainName,
		externalHost: externalHost,
		region:       option.Region,
		hashes:       make(map[string]*sync.Pool),
		hashCounters: make(map[string]*int32),
		filerClient:  filerClient,
	}
	iam.selfServiceRequiresGrant = option.IamSelfServiceRequiresGrant
	iam.allowedOrigins = option.AllowedOrigins

	// Always initialize credential manager with fallback to defaults
	credentialManager, err := credential.NewCredentialManagerWithDefaults(credential.CredentialStoreTypeName(explicitStore))
	if err != nil {
		glog.Fatalf("failed to initialize credential manager: %v", err)
	}

	// For stores that need filer client details, set them temporarily
	// This will be updated to use FilerClient's GetCurrentFiler after FilerClient is created
	if store := credentialManager.GetStore(); store != nil {
		if filerFuncSetter, ok := store.(interface {
			SetFilerAddressFunc(func() pb.ServerAddress, grpc.DialOption)
		}); ok {
			// Temporary setup: use first filer until FilerClient is available
			// See s3api_server.go where this is updated to FilerClient.GetCurrentFiler
			if len(option.Filers) > 0 {
				getFiler := func() pb.ServerAddress {
					if len(option.Filers) > 0 {
						return option.Filers[0]
					}
					return ""
				}
				filerFuncSetter.SetFilerAddressFunc(getFiler, option.GrpcDialOption)
				glog.V(1).Infof("Credential store configured with temporary filer function (will be updated after FilerClient creation)")
			}
		}
	}

	iam.credentialManager = credentialManager
	iam.storeUnread.Store(true)
	iam.stopChan = make(chan struct{})
	iam.reloadCh = make(chan struct{}, 1)
	go iam.reloadRetryLoop()
	iam.inFlight = newInFlightRequests()
	go iam.revalidateLoop()
	iam.grpcDialOption = option.GrpcDialOption

	// First, try to load configurations from file or filer
	startConfigFile := option.Config
	if startConfigFile == "" {
		startConfigFile = option.IamConfig
	}
	iam.sharedConfigFile = isSameFile(option.Config, option.IamConfig)

	if startConfigFile != "" {
		glog.V(3).Infof("loading static config file %s", startConfigFile)
		if err := iam.loadS3ApiConfigurationFromFile(startConfigFile); err != nil {
			glog.Fatalf("fail to load config file %s: %v", startConfigFile, err)
		}
	}

	// Always try to load/merge config from credential manager (filer/db)
	// This ensures we get both static users (from file) and dynamic users (from backend)
	glog.V(3).Infof("loading dynamic config from credential manager")
	if err := iam.loadS3ApiConfigurationFromFiler(option); err != nil {
		glog.Warningf("fail to load config: %v", err)
	}

	// Determine whether to start background polling for updates
	// We poll if using a store that doesn't support real-time events (like Postgres)
	if store := iam.credentialManager.GetStore(); store != nil {
		storeName := store.GetName()
		if storeName == credential.StoreTypePostgres {
			glog.V(1).Infof("Starting background IAM polling for store: %s", storeName)
			go iam.pollIamConfigChanges(1 * time.Minute)
		}
	}

	// Check for AWS environment variables and merge them if present
	// This serves as an in-memory "static" configuration
	iam.loadEnvironmentVariableCredentials()

	// Update credential manager with all static identities (file + env vars)
	// so that listing operations via filer gRPC also include them.
	iam.updateCredentialManagerStaticIdentities()

	// Determine whether to enable S3 authentication based on configuration
	// For "weed mini" without any S3 config, default to allowing all access (isAuthEnabled = false)
	// If any credentials are configured (via file, filer, or env vars), enable authentication
	iam.m.Lock()
	identityCount := len(iam.identities)
	// Pointing the gateway at a config file is the operator asking for
	// authentication. A file that yields no identity - an empty secret mount, a
	// key the proto parser does not recognise - must deny everyone rather than serve
	// the cluster to anonymous callers.
	iam.isAuthEnabled = iam.isAuthEnabled || identityCount > 0 || startConfigFile != ""
	iam.m.Unlock()

	switch {
	case identityCount > 0:
		hasAnyIdentity.Store(true)
		glog.V(1).Infof("S3 authentication enabled (%d identities configured)", identityCount)
	case startConfigFile != "":
		glog.Warningf("S3 config file %s loaded no identities - every request is denied until one is configured", startConfigFile)
	case iam.isEnabled():
		glog.Warningf("S3 identities could not be loaded from the credential store - every request is denied until they are")
	default:
		// No config file and no identities - this is the normal allow-all case
		glog.V(1).Infof("S3 authentication disabled - no credentials configured (allowing all access)")
	}

	return iam
}

// markStaticIdentities records the identities declared by a static config file
// (-config, or -iam.config when it carries inline identities) as immutable, so
// dynamic filer reloads can't overwrite them, and remembers which names that file
// itself declares: a reload reads the file as the full set of its own identities,
// so one that has left the file is dropped by MergeS3ApiConfiguration together
// with its access keys, and its name stops being static. Names that did not come
// from the file (the AWS environment credentials) stay static, because the file
// cannot revoke what it never declared. useStaticConfig stays gated on whether
// any static identity exists, so an advanced-IAM file with no inline identities
// (OIDC/STS only) keeps the dynamic store live.
func (iam *IdentityAccessManagement) markStaticIdentities(config *iam_pb.S3ApiConfiguration) {
	fileNames := make(map[string]bool, len(config.Identities))
	for _, ident := range config.Identities {
		fileNames[ident.Name] = true
	}

	iam.m.Lock()
	defer iam.m.Unlock()
	// staticIdentityNames is the union of the file's own names and the ones added
	// outside it, which no reload of the file may un-protect.
	staticNames := make(map[string]bool, len(fileNames)+len(iam.staticIdentityNames))
	for name := range fileNames {
		staticNames[name] = true
	}
	for name := range iam.staticIdentityNames {
		if !iam.fileIdentityNames[name] {
			staticNames[name] = true
		}
	}
	iam.fileIdentityNames = fileNames
	iam.staticIdentityNames = staticNames

	for _, identity := range iam.identities {
		if iam.staticIdentityNames[identity.Name] {
			identity.IsStatic = true
		}
	}
	iam.useStaticConfig = len(iam.staticIdentityNames) > 0
}

var (
	iamStartupRetryInterval = 2 * time.Second
	iamReloadRetryInterval  = 5 * time.Second
)

// scheduleReload queues a coalesced full configuration reload that retries
// until it succeeds. Safe to call for every IAM config change event: bursts
// collapse into a single reload via the buffered reloadCh.
func (iam *IdentityAccessManagement) scheduleReload(reason string) {
	glog.V(1).Infof("scheduling an IAM reload: %s", reason)
	select {
	case iam.reloadCh <- struct{}{}:
	default:
	}
}

func (iam *IdentityAccessManagement) reloadRetryLoop() {
	for {
		select {
		case <-iam.stopChan:
			return
		case <-iam.reloadCh:
		}
		for {
			err := iam.LoadS3ApiConfigurationFromCredentialManager()
			if err == nil {
				err = iam.storeStaticPolicies()
			}
			if err == nil {
				break
			}
			glog.Warningf("retrying IAM reload: %v", err)
			select {
			case <-iam.stopChan:
				return
			case <-time.After(iamReloadRetryInterval):
			}
		}
	}
}

func (iam *IdentityAccessManagement) pollIamConfigChanges(interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if err := iam.LoadS3ApiConfigurationFromCredentialManager(); err != nil {
				glog.Warningf("failed to reload IAM configuration via polling: %v", err)
			}
		case <-iam.stopChan:
			return
		}
	}
}

func (iam *IdentityAccessManagement) Shutdown() {
	iam.shutdownOnce.Do(func() {
		if iam.stopChan != nil {
			close(iam.stopChan)
		}
		if iam.credentialManager != nil {
			iam.credentialManager.Shutdown()
		}
	})
}

// loadEnvironmentVariableCredentials loads AWS credentials from environment variables
// and adds them as a static admin identity. This function is idempotent and can be
// called multiple times (e.g., after configuration reloads).
func (iam *IdentityAccessManagement) loadEnvironmentVariableCredentials() {
	accessKeyId := os.Getenv("AWS_ACCESS_KEY_ID")
	secretAccessKey := os.Getenv("AWS_SECRET_ACCESS_KEY")

	if accessKeyId == "" || secretAccessKey == "" {
		return
	}

	// Create environment variable identity name
	identityNameSuffix := accessKeyId
	if len(accessKeyId) > 8 {
		identityNameSuffix = accessKeyId[:8]
	}
	identityName := "admin-" + identityNameSuffix

	// Create admin identity with environment variable credentials
	envIdentity := &Identity{
		Name:    identityName,
		Account: &AccountAdmin,
		Credentials: []*Credential{
			{
				AccessKey: accessKeyId,
				SecretKey: secretAccessKey,
			},
		},
		Actions: []Action{
			s3_constants.ACTION_ADMIN,
		},
		PrincipalArn: generatePrincipalArn(identityName),
		IsStatic:     true,
	}

	iam.m.Lock()
	defer iam.m.Unlock()

	// Initialize maps if they are nil
	if iam.staticIdentityNames == nil {
		iam.staticIdentityNames = make(map[string]bool)
	}
	if iam.accessKeyIdent == nil {
		iam.accessKeyIdent = make(map[string]*Identity)
	}
	if iam.nameToIdentity == nil {
		iam.nameToIdentity = make(map[string]*Identity)
	}

	// Check if identity already exists (avoid duplicates)
	exists := false
	for _, ident := range iam.identities {
		if ident.Name == identityName {
			exists = true
			break
		}
	}

	if !exists {
		glog.Infof("Added admin identity from AWS environment variables: name=%s, accessKey=%s", envIdentity.Name, accessKeyId)

		// Add to identities list
		iam.identities = append(iam.identities, envIdentity)

		// Update credential mappings
		iam.accessKeyIdent[accessKeyId] = envIdentity
		iam.nameToIdentity[envIdentity.Name] = envIdentity

		// Treat env var identity as static (immutable)
		iam.staticIdentityNames[envIdentity.Name] = true

		// Ensure defaults exist
		if iam.accounts == nil {
			iam.accounts = make(map[string]*Account)
		}
		iam.accounts[AccountAdmin.Id] = &AccountAdmin
		iam.accounts[AccountAnonymous.Id] = &AccountAnonymous

		if iam.emailAccount == nil {
			iam.emailAccount = make(map[string]*Account)
		}
		iam.emailAccount[AccountAdmin.EmailAddress] = &AccountAdmin
		iam.emailAccount[AccountAnonymous.EmailAddress] = &AccountAnonymous
	}
}

func (iam *IdentityAccessManagement) loadS3ApiConfigurationFromFiler(option *S3ApiServerOption) (err error) {
	// Try to load configuration with retries to handle transient connectivity issues during startup
	for i := 0; i < 10; i++ {
		err = iam.doLoadS3ApiConfigurationFromFiler(option)
		if err == nil {
			return nil
		}
		glog.Warningf("fail to load config from filer (attempt %d/10): %v", i+1, err)
		time.Sleep(iamStartupRetryInterval)
	}
	return err
}

func (iam *IdentityAccessManagement) doLoadS3ApiConfigurationFromFiler(option *S3ApiServerOption) error {
	return iam.LoadS3ApiConfigurationFromCredentialManager()
}

func (iam *IdentityAccessManagement) loadS3ApiConfigurationFromFile(fileName string) error {
	iam.reloadMu.Lock()
	defer iam.reloadMu.Unlock()
	content, readErr := os.ReadFile(fileName)
	if readErr != nil {
		glog.Warningf("fail to read %s : %v", fileName, readErr)
		return fmt.Errorf("fail to read %s : %v", fileName, readErr)
	}

	if unknown := unknownS3ConfigKeys(content); len(unknown) > 0 {
		glog.Warningf("S3 config %s: ignoring unknown top-level keys %v", fileName, unknown)
	}

	// The identities are parsed before KMS is loaded, so a file whose identities don't parse
	// changes neither.
	config, err := parseS3ApiConfiguration(content, true)
	if err != nil {
		return err
	}

	// The identities still apply when the KMS block fails, so a reload can revoke access.
	kmsErr := iam.initializeKMSFromConfig(content)

	// fromStaticFile=true: this file is the source of truth for its static
	// identities, so a reload overwrites them (e.g. a rotated secretKey).
	if err := iam.loadS3ApiConfigurationWithSource(config, true); err != nil {
		return err
	}
	// Identities listed in a config file are static (immutable). Mark them on
	// every load so a reload protects newly added identities too, not just the
	// set present at startup, and push the updated set into the credential
	// manager so reloaded identities still show up in listings and survive
	// later dynamic merges.
	iam.markStaticIdentities(config)
	iam.updateCredentialManagerStaticIdentities()
	iam.resyncIAMManagerPolicies()
	if kmsErr != nil {
		return fmt.Errorf("load KMS: %w", kmsErr)
	}
	return nil
}

// reloadS3ApiConfigurationFromFile reads the config file again. The store is loaded
// after it if a policy or an identity is no longer in the file: the store can have one
// of that name, which had to give way to it. The policy stays until then.
func (iam *IdentityAccessManagement) reloadS3ApiConfigurationFromFile(fileName string) error {
	policies, identities := iam.currentFileNames()
	err := iam.loadS3ApiConfigurationFromFile(fileName)
	nowPolicies, nowIdentities := iam.currentFileNames()
	if hasDropped(policies, nowPolicies) || hasDropped(identities, nowIdentities) {
		iam.scheduleReload(fileName)
	}
	return err
}

func hasDropped[V any](before, now map[string]V) bool {
	for name := range before {
		if _, found := now[name]; !found {
			return true
		}
	}
	return false
}

// currentFileNames returns the policies and the identities of the config file, by
// name. The maps are replaced, never changed.
func (iam *IdentityAccessManagement) currentFileNames() (map[string]*iam_pb.Policy, map[string]bool) {
	iam.m.RLock()
	defer iam.m.RUnlock()
	return iam.filePolicies, iam.fileIdentityNames
}

// nonIdentityS3ConfigKeys are the top-level sections of a config file that
// belong to another subsystem rather than to S3ApiConfiguration: the KMS block,
// and the advanced IAM blocks of a -s3.iam.config file.
var nonIdentityS3ConfigKeys = []string{"kms", "sts", "policy", "providers", "roles"}

// unknownS3ConfigKeys returns the top-level keys the proto parser discards. A
// singular "identity" otherwise loads as an empty config, which denies every
// request with nothing pointing at the mistake.
func unknownS3ConfigKeys(content []byte) []string {
	var root map[string]json.RawMessage
	if err := json.Unmarshal(content, &root); err != nil {
		return nil
	}
	fields := (&iam_pb.S3ApiConfiguration{}).ProtoReflect().Descriptor().Fields()
	var unknown []string
	for key := range root {
		if slices.Contains(nonIdentityS3ConfigKeys, key) || fields.ByName(protoreflect.Name(key)) != nil || fields.ByJSONName(key) != nil {
			continue
		}
		unknown = append(unknown, key)
	}
	slices.Sort(unknown)
	return unknown
}

func (iam *IdentityAccessManagement) LoadS3ApiConfigurationFromBytes(content []byte) error {
	_, err := iam.loadS3ApiConfigurationFromBytes(content, false)
	return err
}

func (iam *IdentityAccessManagement) loadS3ApiConfigurationFromBytes(content []byte, fromStaticFile bool) (*iam_pb.S3ApiConfiguration, error) {
	s3ApiConfiguration, err := parseS3ApiConfiguration(content, fromStaticFile)
	if err != nil {
		return nil, err
	}
	if err := iam.loadS3ApiConfigurationWithSource(s3ApiConfiguration, fromStaticFile); err != nil {
		return nil, err
	}
	return s3ApiConfiguration, nil
}

func parseS3ApiConfiguration(content []byte, fromStaticFile bool) (*iam_pb.S3ApiConfiguration, error) {
	s3ApiConfiguration := &iam_pb.S3ApiConfiguration{}
	if err := filer.ParseS3ConfigurationFromBytes(normalizeAdvancedIAMPolicies(content), s3ApiConfiguration); err != nil {
		glog.Warningf("unmarshal error: %v", err)
		return nil, fmt.Errorf("unmarshal error: %w", err)
	}

	if fromStaticFile && len(s3ApiConfiguration.Groups) > 0 {
		glog.Warningf("ignoring %d groups in static config file: groups are managed via the IAM API", len(s3ApiConfiguration.Groups))
		s3ApiConfiguration.Groups = nil
	}

	if fromStaticFile {
		expandCredentialEnvRefs(s3ApiConfiguration)
	}

	if err := filer.CheckDuplicateAccessKey(s3ApiConfiguration); err != nil {
		return nil, err
	}
	return s3ApiConfiguration, nil
}

// expandCredentialEnvRefs resolves ${VAR} references in the keys of a static
// config file, so a deployment can keep the keys in its own secret store and
// hand them to the process as environment variables. A credential still holding
// an unresolved reference is dropped instead of becoming a literal key, and so
// is the service account it belongs to.
//
// A variable that is set but empty counts as unresolved: a secret store handing
// over a blank value must not leave an access key signed by an empty secret.
func expandCredentialEnvRefs(config *iam_pb.S3ApiConfiguration) {
	expand := func(cred *iam_pb.Credential) bool {
		accessKey, accessResolved := util.ExpandEnvRefs(cred.AccessKey)
		secretKey, secretResolved := util.ExpandEnvRefs(cred.SecretKey)
		if accessResolved && secretResolved {
			cred.AccessKey, cred.SecretKey = accessKey, secretKey
		}
		return accessResolved && secretResolved
	}
	for _, ident := range config.Identities {
		ident.Credentials = slices.DeleteFunc(ident.Credentials, func(cred *iam_pb.Credential) bool {
			if expand(cred) {
				return false
			}
			glog.Warningf("identity %s: dropping credential %s, it references an unset environment variable", ident.Name, cred.AccessKey)
			return true
		})
	}
	config.ServiceAccounts = slices.DeleteFunc(config.ServiceAccounts, func(sa *iam_pb.ServiceAccount) bool {
		if sa.Credential == nil || expand(sa.Credential) {
			return false
		}
		glog.Warningf("service account %s of %s: dropping it, its credential %s references an unset environment variable", sa.Id, sa.ParentUser, sa.Credential.AccessKey)
		return true
	})
}

func (iam *IdentityAccessManagement) loadS3ApiConfiguration(config *iam_pb.S3ApiConfiguration) error {
	return iam.loadS3ApiConfigurationWithSource(config, false)
}

// fromStaticFile lets a config-file reload overwrite its static identities;
// dynamic updates keep them immutable.
func (iam *IdentityAccessManagement) loadS3ApiConfigurationWithSource(config *iam_pb.S3ApiConfiguration, fromStaticFile bool) error {
	// Check if we need to merge with existing static configuration
	iam.m.RLock()
	hasStaticConfig := iam.useStaticConfig && len(iam.staticIdentityNames) > 0
	iam.m.RUnlock()

	// A static config file always merges. It is authoritative for the identities it
	// declares and never for the dynamic store, so a file that no longer declares
	// any identity must not fall back to replacing that store on the next reload.
	if hasStaticConfig || fromStaticFile {
		// Merge mode: a dynamic load is the full store state, so it also reconciles deletions
		return iam.MergeS3ApiConfiguration(config, fromStaticFile, !fromStaticFile)
	}

	// Normal mode: completely replace configuration
	return iam.ReplaceS3ApiConfiguration(config)
}

// ReplaceS3ApiConfiguration completely replaces the current configuration (used when no static config)
func (iam *IdentityAccessManagement) ReplaceS3ApiConfiguration(config *iam_pb.S3ApiConfiguration) error {
	warnFips140ShortSecrets(config)
	var identities []*Identity
	var identityAnonymous *Identity
	accessKeyIdent := make(map[string]*Identity)
	nameToIdentity := make(map[string]*Identity)
	policies := make(map[string]*iam_pb.Policy)
	accounts := make(map[string]*Account)
	emailAccount := make(map[string]*Account)
	foundAccountAdmin := false
	foundAccountAnonymous := false

	for _, account := range config.Accounts {
		glog.V(3).Infof("loading account  name=%s, id=%s", account.DisplayName, account.Id)
		accounts[account.Id] = &Account{
			Id:           account.Id,
			DisplayName:  account.DisplayName,
			EmailAddress: account.EmailAddress,
			declared:     true,
		}
		switch account.Id {
		case AccountAdmin.Id:
			foundAccountAdmin = true
		case AccountAnonymous.Id:
			foundAccountAnonymous = true
		}
		if account.EmailAddress != "" {
			emailAccount[account.EmailAddress] = accounts[account.Id]
		}
	}
	if !foundAccountAdmin {
		accounts[AccountAdmin.Id] = &Account{
			DisplayName:  AccountAdmin.DisplayName,
			EmailAddress: AccountAdmin.EmailAddress,
			Id:           AccountAdmin.Id,
			declared:     true,
		}
		emailAccount[AccountAdmin.EmailAddress] = accounts[AccountAdmin.Id]
	}
	if !foundAccountAnonymous {
		accounts[AccountAnonymous.Id] = &Account{
			DisplayName:  AccountAnonymous.DisplayName,
			EmailAddress: AccountAnonymous.EmailAddress,
			Id:           AccountAnonymous.Id,
			declared:     true,
		}
		emailAccount[AccountAnonymous.EmailAddress] = accounts[AccountAnonymous.Id]
	}
	for _, policy := range config.Policies {
		policies[policy.Name] = policy
	}
	groups := make(map[string]*iam_pb.Group)
	userGroupsMap := make(map[string][]string)
	for _, g := range config.Groups {
		groups[g.Name] = g
		if !g.Disabled {
			for _, member := range g.Members {
				userGroupsMap[member] = append(userGroupsMap[member], g.Name)
			}
		}
	}
	for _, ident := range config.Identities {
		glog.V(3).Infof("loading identity %s (disabled=%v)", ident.Name, ident.Disabled)
		t := &Identity{
			Name:         ident.Name,
			Credentials:  nil,
			Actions:      nil,
			PrincipalArn: generatePrincipalArn(ident.Name),
			Disabled:     ident.Disabled, // false (default) = enabled, true = disabled
			PolicyNames:  ident.PolicyNames,
			Claims:       userTagClaims(ident.Tags),
			Certificates: ident.Certificates,
		}
		if ident.Name == AccountAnonymous.Id {
			t.Account = &AccountAnonymous
			identityAnonymous = t
		} else {
			t.Account = resolveIdentityAccount(ident, accounts, emailAccount)
		}

		for _, action := range ident.Actions {
			t.Actions = append(t.Actions, Action(action))
		}
		for _, cred := range ident.Credentials {
			t.Credentials = append(t.Credentials, &Credential{
				AccessKey: cred.AccessKey,
				SecretKey: cred.SecretKey,
				Status:    cred.Status, // Load access key status
			})
			accessKeyIdent[cred.AccessKey] = t
		}
		identities = append(identities, t)
		nameToIdentity[t.Name] = t
	}

	// Load service accounts and add their credentials to the parent identity
	for _, sa := range config.ServiceAccounts {
		if sa.Credential == nil || sa.Credential.AccessKey == "" {
			continue
		}

		// Skip disabled service accounts - they should not be able to authenticate
		if sa.Disabled {
			glog.V(3).Infof("Skipping disabled service account %s", sa.Id)
			continue
		}

		// Find the parent identity
		parentIdent, ok := nameToIdentity[sa.ParentUser]
		if !ok {
			glog.Warningf("Service account %s has non-existent parent user %s, skipping", sa.Id, sa.ParentUser)
			continue
		}

		// Add service account credential to parent identity with expiration
		cred := &Credential{
			AccessKey:  sa.Credential.AccessKey,
			SecretKey:  sa.Credential.SecretKey,
			Status:     sa.Credential.Status,
			Expiration: sa.Expiration, // Populate expiration from service account
		}
		parentIdent.Credentials = append(parentIdent.Credentials, cred)
		accessKeyIdent[sa.Credential.AccessKey] = identityForServiceAccount(parentIdent, sa, cred)
		glog.V(3).Infof("Loaded service account %s for parent %s (expiration: %d)", sa.Id, sa.ParentUser, sa.Expiration)
	}

	iam.m.Lock()
	// Save existing environment-based identities before replacement
	// This ensures AWS_ACCESS_KEY_ID credentials are preserved
	envIdentities := make([]*Identity, 0)
	for _, ident := range iam.identities {
		if ident.IsStatic && strings.HasPrefix(ident.Name, "admin-") {
			// This is an environment-based admin identity, preserve it
			envIdentities = append(envIdentities, ident)
		}
	}

	// atomically switch
	iam.identities = identities
	iam.identityAnonymous = identityAnonymous
	iam.accounts = accounts
	iam.emailAccount = emailAccount
	iam.nameToIdentity = nameToIdentity
	iam.accessKeyIdent = accessKeyIdent
	iam.policies = policies
	iam.groups = groups
	iam.userGroups = userGroupsMap
	iam.rebuildIAMPolicyEngineLocked()
	iam.recheckAdminActionsLocked()

	// Re-add environment-based identities that were preserved
	for _, envIdent := range envIdentities {
		// Check if this identity already exists in the new config
		exists := false
		for _, ident := range iam.identities {
			if ident.Name == envIdent.Name {
				exists = true
				break
			}
		}
		if !exists {
			if len(envIdent.Credentials) == 0 {
				continue
			}
			if owner := iam.accessKeyIdent[envIdent.Credentials[0].AccessKey]; owner != nil {
				glog.Warningf("access key %s of %s is ignored: it is the one from the environment", envIdent.Credentials[0].AccessKey, owner.Name)
			}
			iam.identities = append(iam.identities, envIdent)
			iam.accessKeyIdent[envIdent.Credentials[0].AccessKey] = envIdent
			iam.nameToIdentity[envIdent.Name] = envIdent
		}
	}

	// Update authentication state based on whether identities exist
	// Once enabled, keep it enabled (one-way toggle)
	authJustEnabled := iam.updateAuthenticationState(len(iam.identities))
	iam.m.Unlock()

	if authJustEnabled {
		glog.V(1).Infof("S3 authentication enabled - credentials were added dynamically")
	}

	// Re-add environment variable credentials if they exist
	// This ensures env var credentials persist across configuration reloads
	iam.loadEnvironmentVariableCredentials()

	// Log configuration summary - always log to help debugging
	glog.V(1).Infof("Loaded %d identities, %d accounts, %d access keys. Auth enabled: %v",
		len(iam.identities), len(iam.accounts), len(iam.accessKeyIdent), iam.isAuthEnabled)

	if glog.V(2) {
		glog.V(2).Infof("Access key to identity mapping:")
		iam.m.RLock()
		for accessKey, identity := range iam.accessKeyIdent {
			glog.V(2).Infof("  %s -> %s (actions: %d)", accessKey, identity.Name, len(identity.Actions))
		}
		iam.m.RUnlock()
	}

	iam.revalidateInFlight()
	return nil
}

// MergeS3ApiConfiguration adds/updates dynamic identities while preserving static
// ones. A config-file reload (fromStaticFile) may also overwrite its static
// identities, and is authoritative for the ones that file declares: an identity
// it no longer lists is dropped here, with its access keys.
// isFullState marks config as the complete store snapshot, so dynamic identities
// absent from it are removed; partial merges (a single pushed identity) pass false.
func (iam *IdentityAccessManagement) MergeS3ApiConfiguration(config *iam_pb.S3ApiConfiguration, fromStaticFile bool, isFullState bool) error {
	warnFips140ShortSecrets(config)
	// Start with current configuration (which includes static identities)
	iam.m.RLock()
	identities := make([]*Identity, len(iam.identities))
	copy(identities, iam.identities)
	identityAnonymous := iam.identityAnonymous
	accessKeyIdent := make(map[string]*Identity)
	for k, v := range iam.accessKeyIdent {
		accessKeyIdent[k] = v
	}
	nameToIdentity := make(map[string]*Identity)
	for k, v := range iam.nameToIdentity {
		nameToIdentity[k] = v
	}
	accounts := make(map[string]*Account)
	for k, v := range iam.accounts {
		accounts[k] = v
	}
	emailAccount := make(map[string]*Account)
	for k, v := range iam.emailAccount {
		emailAccount[k] = v
	}
	staticNames := make(map[string]bool)
	for k, v := range iam.staticIdentityNames {
		staticNames[k] = v
	}
	fileNames := make(map[string]bool)
	for k, v := range iam.fileIdentityNames {
		fileNames[k] = v
	}
	iam.m.RUnlock()

	// Process accounts from dynamic config (can add new accounts, and declare
	// those that were only known from an identity)
	for _, account := range config.Accounts {
		existing, exists := accounts[account.Id]
		if !exists || !existing.declared {
			if exists && emailAccount[existing.EmailAddress] == existing {
				delete(emailAccount, existing.EmailAddress)
			}
			glog.V(3).Infof("adding dynamic account: name=%s, id=%s", account.DisplayName, account.Id)
			accounts[account.Id] = &Account{
				Id:           account.Id,
				DisplayName:  account.DisplayName,
				EmailAddress: account.EmailAddress,
				declared:     true,
			}
			if account.EmailAddress != "" {
				emailAccount[account.EmailAddress] = accounts[account.Id]
			}
		}
	}

	// Ensure default accounts exist
	if _, exists := accounts[AccountAdmin.Id]; !exists {
		accounts[AccountAdmin.Id] = &Account{
			DisplayName:  AccountAdmin.DisplayName,
			EmailAddress: AccountAdmin.EmailAddress,
			Id:           AccountAdmin.Id,
			declared:     true,
		}
		emailAccount[AccountAdmin.EmailAddress] = accounts[AccountAdmin.Id]
	}
	if _, exists := accounts[AccountAnonymous.Id]; !exists {
		accounts[AccountAnonymous.Id] = &Account{
			DisplayName:  AccountAnonymous.DisplayName,
			EmailAddress: AccountAnonymous.EmailAddress,
			Id:           AccountAnonymous.Id,
			declared:     true,
		}
		emailAccount[AccountAnonymous.EmailAddress] = accounts[AccountAnonymous.Id]
	}

	// The store may have an access key id that is in the config file or the environment, for
	// example from before it was there. It keeps its static owner.
	hasStaticOwner := func(accessKey, name string) bool {
		owner := accessKeyIdent[accessKey]
		if fromStaticFile || owner == nil || !owner.IsStatic {
			return false
		}
		glog.Warningf("access key %s of %s is ignored: it belongs to %s in the configuration of the server", accessKey, name, owner.Name)
		return true
	}

	for _, ident := range config.Identities {
		// Static identities are immutable to dynamic updates, but the config file can update them.
		if !fromStaticFile && staticNames[ident.Name] {
			glog.V(3).Infof("skipping static identity %s (immutable)", ident.Name)
			continue
		}

		glog.V(3).Infof("loading/updating identity %s (disabled=%v)", ident.Name, ident.Disabled)
		t := &Identity{
			Name:         ident.Name,
			Credentials:  nil,
			Actions:      nil,
			PrincipalArn: generatePrincipalArn(ident.Name),
			Disabled:     ident.Disabled,
			PolicyNames:  ident.PolicyNames,
			Claims:       userTagClaims(ident.Tags),
			Certificates: ident.Certificates,
			// File identities are static; set it here so the published identity is
			// never briefly observable as non-static (RemoveIdentity guards on it).
			IsStatic: fromStaticFile,
		}

		if ident.Name == AccountAnonymous.Id {
			t.Account = &AccountAnonymous
			identityAnonymous = t
		} else {
			t.Account = resolveIdentityAccount(ident, accounts, emailAccount)
		}

		for _, action := range ident.Actions {
			t.Actions = append(t.Actions, Action(action))
		}
		for _, cred := range ident.Credentials {
			if hasStaticOwner(cred.AccessKey, ident.Name) {
				continue
			}
			t.Credentials = append(t.Credentials, &Credential{
				AccessKey: cred.AccessKey,
				SecretKey: cred.SecretKey,
				Status:    cred.Status,
			})
			accessKeyIdent[cred.AccessKey] = t
		}

		// Update or add the identity
		existingIdx := -1
		for i, existing := range identities {
			if existing.Name == ident.Name {
				existingIdx = i
				break
			}
		}

		if existingIdx >= 0 {
			// Before replacing, remove stale accessKeyIdent entries for the old identity
			oldIdentity := identities[existingIdx]
			for _, oldCred := range oldIdentity.Credentials {
				// Only remove if it still points to this identity
				if accessKeyIdent[oldCred.AccessKey].belongsTo(oldIdentity) {
					delete(accessKeyIdent, oldCred.AccessKey)
				}
			}
			// Replace existing dynamic identity
			identities[existingIdx] = t
		} else {
			// Add new dynamic identity
			identities = append(identities, t)
		}
		nameToIdentity[t.Name] = t
	}

	// Reconcile against the loaded state. A store snapshot owns the dynamic
	// identities it no longer has; a static config file owns the identities that
	// file declares, so one that has left the file is removed here with its access
	// keys - otherwise a key revoked by editing the file keeps authenticating
	// until the process restarts.
	if isFullState || fromStaticFile {
		present := make(map[string]bool, len(config.Identities))
		for _, ident := range config.Identities {
			present[ident.Name] = true
		}
		kept := identities[:0]
		for _, existing := range identities {
			var drop bool
			if fromStaticFile {
				// Only the identities the file declared before are its to revoke:
				// the AWS environment credentials and the dynamic filer-managed
				// identities are left alone.
				drop = fileNames[existing.Name] && !present[existing.Name]
			} else {
				drop = !staticNames[existing.Name] && !present[existing.Name]
			}
			if !drop {
				kept = append(kept, existing)
				continue
			}
			delete(nameToIdentity, existing.Name)
			for _, cred := range existing.Credentials {
				if accessKeyIdent[cred.AccessKey].belongsTo(existing) {
					delete(accessKeyIdent, cred.AccessKey)
				}
			}
			if identityAnonymous == existing {
				identityAnonymous = nil
			}
		}
		identities = kept
	}

	// Process service accounts from dynamic config
	for _, sa := range config.ServiceAccounts {
		if sa.Credential == nil || sa.Credential.AccessKey == "" {
			continue
		}

		// Skip disabled service accounts
		if sa.Disabled {
			glog.V(3).Infof("Skipping disabled service account %s", sa.Id)
			continue
		}

		// Find the parent identity
		parentIdent, ok := nameToIdentity[sa.ParentUser]
		if !ok {
			glog.Warningf("Service account %s has non-existent parent user %s, skipping", sa.Id, sa.ParentUser)
			continue
		}

		// Same static-parent rule as identities above.
		if !fromStaticFile && staticNames[sa.ParentUser] {
			glog.V(3).Infof("Skipping service account %s for static parent %s", sa.Id, sa.ParentUser)
			continue
		}

		if hasStaticOwner(sa.Credential.AccessKey, "service account "+sa.Id) {
			continue
		}

		// Check if this access key already exists in parent's credentials to avoid duplicates
		var existingCredential *Credential
		for _, existingCred := range parentIdent.Credentials {
			if existingCred.AccessKey == sa.Credential.AccessKey {
				existingCredential = existingCred
				break
			}
		}

		if existingCredential != nil {
			glog.V(3).Infof("Service account %s credential already exists for parent %s, skipping", sa.Id, sa.ParentUser)
			// Ensure accessKeyIdent mapping is correct
			accessKeyIdent[sa.Credential.AccessKey] = identityForServiceAccount(parentIdent, sa, existingCredential)
			continue
		}

		// Add service account credential to parent identity
		cred := &Credential{
			AccessKey:  sa.Credential.AccessKey,
			SecretKey:  sa.Credential.SecretKey,
			Status:     sa.Credential.Status,
			Expiration: sa.Expiration,
		}
		parentIdent.Credentials = append(parentIdent.Credentials, cred)
		accessKeyIdent[sa.Credential.AccessKey] = identityForServiceAccount(parentIdent, sa, cred)
		glog.V(3).Infof("Loaded service account %s for dynamic parent %s (expiration: %d)", sa.Id, sa.ParentUser, sa.Expiration)
	}

	iam.m.Lock()
	// atomically switch
	iam.identities = identities
	iam.identityAnonymous = identityAnonymous
	iam.accounts = accounts
	iam.emailAccount = emailAccount
	iam.nameToIdentity = nameToIdentity
	iam.accessKeyIdent = accessKeyIdent

	// Apply policy changes to the live map rather than swapping in a snapshot
	// taken before this merge prepared: a policy committed in the meantime (a
	// pushed inline document or a PutPolicy update) must not be discarded.
	if iam.policies == nil {
		iam.policies = make(map[string]*iam_pb.Policy)
	}
	for _, policy := range config.Policies {
		iam.policies[policy.Name] = policy
	}
	if fromStaticFile {
		filePolicies := make(map[string]*iam_pb.Policy, len(config.Policies))
		for _, policy := range config.Policies {
			filePolicies[policy.Name] = policy
		}
		iamConfigPolicies := iam.iamConfigPolicies
		if iam.sharedConfigFile {
			iamConfigPolicies = withoutRemovedPolicies(iamConfigPolicies, iam.filePolicies, filePolicies)
		}
		iam.setStaticPoliciesLocked(filePolicies, iamConfigPolicies)
	}
	// full snapshot: drop dynamic policies the store no longer has
	if isFullState {
		presentPolicies := make(map[string]bool, len(config.Policies))
		for _, policy := range config.Policies {
			presentPolicies[policy.Name] = true
		}
		for name := range iam.policies {
			if iam.staticPolicies[name] == nil && !presentPolicies[name] {
				delete(iam.policies, name)
			}
		}
	}

	// Groups: a full snapshot is authoritative even when empty (last group
	// deleted); partial updates pass nil Groups and preserve existing state.
	// Groups: a full snapshot is authoritative, even when empty (last group
	// deleted). Partial updates pass nil Groups and preserve existing state;
	// static config files never carry groups (stripped at load).
	if isFullState || config.Groups != nil {
		mergedGroups := make(map[string]*iam_pb.Group)
		mergedUserGroups := make(map[string][]string)
		for _, g := range config.Groups {
			mergedGroups[g.Name] = g
			if !g.Disabled {
				for _, member := range g.Members {
					mergedUserGroups[member] = append(mergedUserGroups[member], g.Name)
				}
			}
		}
		iam.groups = mergedGroups
		iam.userGroups = mergedUserGroups
	}
	iam.rebuildIAMPolicyEngineLocked()
	iam.recheckAdminActionsLocked()
	// Update authentication state based on whether identities exist
	// Once enabled, keep it enabled (one-way toggle)
	authJustEnabled := iam.updateAuthenticationState(len(identities))
	iam.m.Unlock()

	if authJustEnabled {
		glog.V(1).Infof("S3 authentication enabled because credentials were added dynamically")
	}

	// Log configuration summary
	staticCount := len(staticNames)
	dynamicCount := len(identities) - staticCount
	glog.V(1).Infof("Merged config: %d static + %d dynamic identities = %d total, %d accounts, %d access keys. Auth enabled: %v",
		staticCount, dynamicCount, len(identities), len(accounts), len(accessKeyIdent), iam.isAuthEnabled)

	if glog.V(2) {
		glog.V(2).Infof("Access key to identity mapping:")
		for accessKey, identity := range accessKeyIdent {
			identityType := "dynamic"
			if staticNames[identity.Name] {
				identityType = "static"
			}
			glog.V(2).Infof("  %s -> %s (%s, actions: %d)", accessKey, identity.Name, identityType, len(identity.Actions))
		}
	}

	iam.revalidateInFlight()
	return nil
}

func (iam *IdentityAccessManagement) RemoveIdentity(name string) {
	glog.V(1).Infof("IAM: remove identity %s", name)
	defer iam.revalidateInFlight()
	iam.reloadMu.Lock()
	defer iam.reloadMu.Unlock()
	iam.m.Lock()
	defer iam.m.Unlock()

	iam.removeIdentityLocked(name)
}

func (iam *IdentityAccessManagement) removeIdentityLocked(name string) {
	identity, ok := iam.nameToIdentity[name]
	if !ok {
		return
	}

	if identity.IsStatic {
		glog.V(1).Infof("IAM: skipping removal of static identity %s (immutable)", name)
		return
	}

	// Remove from identities slice
	for i, ident := range iam.identities {
		if ident.Name == name {
			iam.identities = append(iam.identities[:i], iam.identities[i+1:]...)
			break
		}
	}

	// Remove from maps
	delete(iam.nameToIdentity, name)
	for _, cred := range identity.Credentials {
		if iam.accessKeyIdent[cred.AccessKey].belongsTo(identity) {
			delete(iam.accessKeyIdent, cred.AccessKey)
		}
	}

	if identity == iam.identityAnonymous {
		iam.identityAnonymous = nil
	}
}

// sharedStore is the credential store, or nil if other servers do not change it. A push can be
// late, so what it brings is then read from there: two servers may have changed it in another
// order than their pushes arrive.
func (iam *IdentityAccessManagement) sharedStore() credential.CredentialStore {
	if iam.credentialManager == nil {
		return nil
	}
	store := iam.credentialManager.GetStore()
	if store == nil || store.GetName() == credential.StoreTypeMemory {
		return nil
	}
	return store
}

// UpsertIdentity follows a push of a user.
func (iam *IdentityAccessManagement) UpsertIdentity(ident *iam_pb.Identity) error {
	if ident == nil {
		return fmt.Errorf("upsert identity failed: nil identity")

	}
	if ident.Name == "" {
		return fmt.Errorf("upsert identity failed: empty identity name")
	}
	glog.V(1).Infof("IAM: upsert identity %s", ident.Name)
	// Serialize the store reads below with the merge that publishes them:
	// reloadMu already gives full reloads the same snapshot-through-commit
	// ordering, so a document read here cannot overwrite a newer copy that a
	// concurrent push or reload committed in the meantime.
	iam.reloadMu.Lock()
	defer iam.reloadMu.Unlock()
	if store := iam.sharedStore(); store != nil {
		stored, err := store.GetUser(context.Background(), ident.Name)
		if errors.Is(err, credential.ErrUserNotFound) {
			glog.V(1).Infof("IAM: identity %s was deleted meanwhile", ident.Name)
			iam.m.Lock()
			iam.removeIdentityLocked(ident.Name)
			iam.m.Unlock()
			iam.revalidateInFlight()
			return nil
		}
		if err != nil {
			iam.scheduleReload("user " + ident.Name + " could not be read")
			return err
		}
		ident = stored
	}
	config := &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{ident},
	}
	// The wire proto lacks runtime inline policy names; merging it raw would
	// drop them until the next reload and authorize by flattened Actions.
	// Reattach the names and their documents, scoped to this identity: a name
	// without its document would deny requests the policy allows until the
	// next reload.
	if iam.credentialManager != nil {
		if store, ok := iam.credentialManager.GetStore().(credential.InlinePolicyStore); ok {
			policyNames, err := store.ListUserInlinePolicies(context.Background(), ident.Name)
			if err != nil {
				return err
			}
			for _, policyName := range policyNames {
				runtimeName := inlinePolicyRuntimeName(ident.Name, policyName)
				ident.PolicyNames = appendUniquePolicyName(ident.PolicyNames, runtimeName)
				doc, err := store.GetUserInlinePolicy(context.Background(), ident.Name, policyName)
				if err != nil {
					return err
				}
				if doc == nil {
					continue
				}
				content, err := json.Marshal(doc)
				if err != nil {
					return fmt.Errorf("failed to marshal inline policy %q for user %q: %w", policyName, ident.Name, err)
				}
				config.Policies = append(config.Policies, &iam_pb.Policy{Name: runtimeName, Content: string(content)})
			}
		}
		// The proto carries only the user's own keys; the merge replaces the
		// identity, so its service account keys have to come from the store.
		serviceAccounts, err := iam.credentialManager.ListServiceAccounts(context.Background())
		if err != nil {
			return err
		}
		for _, sa := range serviceAccounts {
			if sa.ParentUser == ident.Name {
				config.ServiceAccounts = append(config.ServiceAccounts, sa)
			}
		}
	}
	if err := iam.MergeS3ApiConfiguration(config, false, false); err != nil {
		return err
	}
	if len(config.Policies) > 0 {
		iam.resyncIAMManagerPolicies()
	}
	return nil
}

// isEnabled reports whether S3 auth should be enforced for this server.
//
// It is until the credential store was read once, and after that by
// isAuthEnabled, which is set when:
//   - any locally managed identities/credentials are loaded (file/filer/env), or
//   - the operator names a config file, whether or not it yields an identity, or
//   - the operator passes -s3.iam.config, which triggers EnableAuthEnforcement
//     at startup time even before any identities sync in.
//
// Earlier versions also treated `iam.iamIntegration != nil` as a signal to
// enforce auth, on the assumption that a non-nil integration implied an
// explicitly configured external IAM provider. That assumption broke once
// EnableIam (mini's default) started initialising the integration with empty
// defaults so the embedded IAM API and OIDC-subscribe paths have somewhere
// to plug in. With no signing key and no identities, that path still forced
// auth on and rejected every anonymous request to `docker run seaweedfs`
// (#9557). The fix is to keep the integration available without flipping
// enforcement; explicit setups call EnableAuthEnforcement themselves.
func (iam *IdentityAccessManagement) isEnabled() bool {
	// In this order: a load sets isAuthEnabled before it clears storeUnread.
	return iam.storeUnread.Load() || iam.isAuthEnabled
}

func (iam *IdentityAccessManagement) updateAuthenticationState(identitiesCount int) bool {
	if !iam.isAuthEnabled && identitiesCount > 0 {
		iam.isAuthEnabled = true
		hasAnyIdentity.Store(true)
		return true
	}
	return false
}

// hasAnyIdentity is a package-level signal for callers (like `weed mini`'s
// welcome banner) that need to know whether any S3 credentials are configured
// without holding an IdentityAccessManagement reference. Flipped to true the
// first time any identity is observed; never reset.
var hasAnyIdentity atomic.Bool

// HasAnyIdentity reports whether any S3 identity has been registered with the
// IAM subsystem during the lifetime of this process (static config, env vars,
// or filer-stored identities). Safe to call from any goroutine.
func HasAnyIdentity() bool {
	return hasAnyIdentity.Load()
}

func (iam *IdentityAccessManagement) IsStaticConfig() bool {
	iam.m.RLock()
	defer iam.m.RUnlock()
	return iam.useStaticConfig
}

// IsStaticIdentity checks if an identity was loaded from the static config file
func (iam *IdentityAccessManagement) IsStaticIdentity(identityName string) bool {
	iam.m.RLock()
	defer iam.m.RUnlock()
	return iam.staticIdentityNames[identityName]
}

// updateCredentialManagerStaticIdentities syncs the current set of static
// identities to the credential manager. Call this after any operation that
// changes static identities (startup, config file reload, etc.).
func (iam *IdentityAccessManagement) updateCredentialManagerStaticIdentities() {
	if iam.credentialManager != nil {
		iam.credentialManager.SetStaticIdentities(iam.GetStaticIdentities())
	}
}

// GetStaticIdentities returns protobuf representations of all static identities.
// This is used to include static identities in listing operations (ListUsers, etc.)
func (iam *IdentityAccessManagement) GetStaticIdentities() []*iam_pb.Identity {
	iam.m.RLock()
	defer iam.m.RUnlock()

	var result []*iam_pb.Identity
	for _, ident := range iam.identities {
		if !ident.IsStatic {
			continue
		}
		var policyNames []string
		if len(ident.PolicyNames) > 0 {
			policyNames = make([]string, len(ident.PolicyNames))
			copy(policyNames, ident.PolicyNames)
		}
		pbIdent := &iam_pb.Identity{
			Name:        ident.Name,
			Disabled:    ident.Disabled,
			PolicyNames: policyNames,
			IsStatic:    true,
		}
		for _, action := range ident.Actions {
			pbIdent.Actions = append(pbIdent.Actions, string(action))
		}
		for _, cred := range ident.Credentials {
			pbIdent.Credentials = append(pbIdent.Credentials, &iam_pb.Credential{
				AccessKey: cred.AccessKey,
				SecretKey: cred.SecretKey,
				Status:    cred.Status,
			})
		}
		if ident.Account != nil {
			pbIdent.Account = &iam_pb.Account{
				Id:           ident.Account.Id,
				DisplayName:  ident.Account.DisplayName,
				EmailAddress: ident.Account.EmailAddress,
			}
		}
		result = append(result, pbIdent)
	}
	return result
}

func (iam *IdentityAccessManagement) lookupByAccessKey(accessKey string) (identity *Identity, cred *Credential, found bool) {
	iam.m.RLock()
	defer iam.m.RUnlock()

	// Helper function to truncate access key for logging to avoid credential exposure
	truncate := func(key string) string {
		const mask = "***"
		if len(key) > 4 {
			return key[:4] + mask
		}
		// For very short keys, never log the full key
		return mask
	}

	truncatedKey := truncate(accessKey)

	glog.V(4).Infof("Looking up access key: %s (len=%d, total keys registered: %d)",
		truncatedKey, len(accessKey), len(iam.accessKeyIdent))

	if ident, ok := iam.accessKeyIdent[accessKey]; ok {
		// Check if user is disabled
		if ident.Disabled {
			glog.V(2).Infof("User %s is disabled, rejecting access key %s", ident.Name, truncatedKey)
			return nil, nil, false
		}

		for _, credential := range ident.Credentials {
			if credential.AccessKey == accessKey {
				// Check if access key is inactive (empty Status treated as Active for backward compatibility)
				if credential.Status == iamAccessKeyStatusInactive {
					glog.V(2).Infof("Access key %s for identity %s is inactive", truncatedKey, ident.Name)
					return nil, nil, false
				}
				glog.V(4).Infof("Found access key %s for identity %s", truncatedKey, ident.Name)
				return ident, credential, true
			}
		}
	}

	glog.V(2).Infof("Could not find access key %s (len=%d). Available keys: %d, Auth enabled: %v",
		truncatedKey, len(accessKey), len(iam.accessKeyIdent), iam.isAuthEnabled)

	// Log all registered access keys at higher verbosity for debugging
	if glog.V(3) {
		glog.V(3).Infof("Registered access keys:")
		for key := range iam.accessKeyIdent {
			glog.V(3).Infof("  - %s (len=%d)", truncate(key), len(key))
		}
	}

	return nil, nil, false
}

// LookupByAccessKey is an exported wrapper for lookupByAccessKey.
// It returns the identity and credential associated with the given access key.
//
// WARNING: The returned pointers reference internal data structures.
// Callers MUST NOT modify the returned Identity or Credential objects.
// If mutation is needed, make a copy first.
func (iam *IdentityAccessManagement) LookupByAccessKey(accessKey string) (identity *Identity, cred *Credential, found bool) {
	return iam.lookupByAccessKey(accessKey)
}

// LookupAnonymous returns the anonymous identity if it exists and is not disabled.
func (iam *IdentityAccessManagement) LookupAnonymous() (identity *Identity, found bool) {
	iam.m.RLock()
	defer iam.m.RUnlock()
	if iam.identityAnonymous != nil && !iam.identityAnonymous.Disabled {
		return iam.identityAnonymous, true
	}
	return nil, false
}

// authenticateUnsigned names the identity of a request that carries no
// signature or token: the one matching the client certificate the gateway
// verified, else the anonymous identity. It returns no identity when neither
// applies, when more than one identity matches the certificate, or when the
// certificate has expired.
func (iam *IdentityAccessManagement) authenticateUnsigned(r *http.Request) (*Identity, s3err.ErrorCode, string) {
	if identity, matches := iam.lookupByCertificate(r); matches > 0 {
		if matches > 1 {
			glog.Warningf("client certificate %q matches %d identities", r.TLS.VerifiedChains[0][0].Subject, matches)
			return nil, s3err.ErrAccessDenied, "Certificate"
		}
		if identity.Disabled {
			return nil, s3err.ErrAccessDenied, "Certificate"
		}
		end := security.ClientCertificateEnd(r.TLS)
		if end.Before(policy_engine.RequestTime(r)) {
			glog.V(1).Infof("client certificate %q of %s has expired since its connection was opened", r.TLS.VerifiedChains[0][0].Subject, identity.Name)
			return nil, s3err.ErrAccessDenied, "Certificate"
		}
		for _, m := range identity.Certificates {
			if certificateMatches(m, r.TLS.VerifiedChains[0][0]) {
				s3_constants.RecordUnsignedIdentity(r.Context(), identity.Name, certificateEntry(m))
				break
			}
		}
		s3_constants.RecordCredentialExpiration(r.Context(), end.Unix())
		return identity, s3err.ErrNone, "Certificate"
	}
	if identity, found := iam.LookupAnonymous(); found {
		s3_constants.RecordUnsignedIdentity(r.Context(), identity.Name, "")
		return identity, s3err.ErrNone, "Anonymous"
	}
	return nil, s3err.ErrAccessDenied, "Anonymous"
}

// isAnonymousRequest reports a request that carries no signature or token and
// whose client certificate names no identity.
func (iam *IdentityAccessManagement) isAnonymousRequest(r *http.Request) bool {
	switch getRequestAuthType(r) {
	case authTypeAnonymous:
	case authTypeStreamingUnsigned:
		// This names the encoding of the body. The request can be signed all the same.
		if isRequestSignatureV4(r) || isRequestPresignedSignatureV4(r) || isRequestJWT(r) {
			return false
		}
	default:
		return false
	}
	_, matches := iam.lookupByCertificate(r)
	return matches == 0
}

// everyone is the caller of an anonymous request while no identity is configured for
// those. It has no permissions of its own: a bucket policy has to allow what it does.
var everyone = &Identity{Name: s3_constants.AccountAnonymousId, Account: &AccountAnonymous}

// ifAllowedToEveryone returns everyone if that is the caller of the request and the policy
// of the bucket allows it, and nil otherwise.
func (iam *IdentityAccessManagement) ifAllowedToEveryone(r *http.Request, action Action) *Identity {
	if anyone := iam.asEveryone(r); anyone != nil && iam.authorizeRequest(r, anyone, action) == s3err.ErrNone {
		return anyone
	}
	return nil
}

// asEveryone returns everyone for an anonymous request on a bucket with a policy, and
// nil for any other request. The policy itself is for identities only, as in AWS.
func (iam *IdentityAccessManagement) asEveryone(r *http.Request) *Identity {
	bucket, object := s3_constants.GetBucketAndObject(r)
	if bucket == "" || iam.policyEngine == nil || !iam.isAnonymousRequest(r) {
		return nil
	}
	if (object == "" || object == "/") && r.URL.Query().Has("policy") {
		return nil
	}
	iam.m.RLock()
	disabled := iam.identityAnonymous != nil && iam.identityAnonymous.Disabled
	iam.m.RUnlock()
	if disabled {
		return nil
	}
	if iam.primeBucketForIAM != nil {
		iam.primeBucketForIAM(bucket)
	}
	if !iam.policyEngine.HasPolicyForBucket(bucket) {
		return nil
	}
	return everyone
}

// lookupByCertificate returns an identity the client certificate the gateway
// verified matches, and how many identities it matches. A certificate that the
// page of another website had the browser present matches none.
func (iam *IdentityAccessManagement) lookupByCertificate(r *http.Request) (match *Identity, matches int) {
	if iam == nil || r.TLS == nil || len(r.TLS.VerifiedChains) == 0 || len(r.TLS.VerifiedChains[0]) == 0 {
		return nil, 0
	}
	cert := r.TLS.VerifiedChains[0][0]
	iam.m.RLock()
	defer iam.m.RUnlock()
	for _, identity := range iam.identities {
		if slices.ContainsFunc(identity.Certificates, func(m *iam_pb.CertificateMatch) bool { return certificateMatches(m, cert) }) {
			match = identity
			matches++
		}
	}
	if matches > 0 && !iam.certificateOriginAllowed(r) {
		glog.V(1).Infof("client certificate refused for origin %q from %s", r.Header.Get("Origin"), r.RemoteAddr)
		return nil, 0
	}
	return match, matches
}

// certificateOriginAllowed keeps other websites from riding on a certificate
// that a browser presents by itself. "*" allows none of them, and neither do the
// CORS rules of a bucket: its owner could have a visitor copy from others.
func (iam *IdentityAccessManagement) certificateOriginAllowed(r *http.Request) bool {
	origin := r.Header.Get("Origin")
	if origin == "" {
		// A <script> or <img> is loaded without an Origin. A followed link is
		// too, but the page that has it does not see the answer.
		site := r.Header.Get("Sec-Fetch-Site")
		return site != "cross-site" && site != "same-site" || r.Header.Get("Sec-Fetch-Mode") == "navigate"
	}
	return strings.EqualFold(origin, "https://"+r.Host) || origin != "*" && slices.Contains(iam.allowedOrigins, origin)
}

func certificateMatches(m *iam_pb.CertificateMatch, cert *x509.Certificate) bool {
	if m.GetUriSan() == "" && m.GetDnsSan() == "" && m.GetSubjectCn() == "" {
		return false
	}
	if m.GetUriSan() != "" && !slices.ContainsFunc(cert.URIs, func(u *url.URL) bool { return u.String() == m.GetUriSan() }) {
		return false
	}
	if m.GetDnsSan() != "" && !slices.ContainsFunc(cert.DNSNames, func(name string) bool { return strings.EqualFold(name, m.GetDnsSan()) }) {
		return false
	}
	return m.GetSubjectCn() == "" || cert.Subject.CommonName == m.GetSubjectCn()
}

// certificateEntry is an entry of an identity's certificates as its sessions have it.
func certificateEntry(m *iam_pb.CertificateMatch) string {
	entry, _ := json.Marshal([]string{m.GetUriSan(), m.GetDnsSan(), m.GetSubjectCn()})
	return string(entry)
}

// unsignedIdentityLive tells whether the identity that RecordUnsignedIdentity stored
// would still get a request without a key.
func (iam *IdentityAccessManagement) unsignedIdentityLive(name, certificate string) bool {
	if certificate == "" {
		identity, found := iam.LookupAnonymous()
		return found && identity.Name == name
	}
	identity := iam.lookupByIdentityName(name)
	return identity != nil && !identity.Disabled &&
		slices.ContainsFunc(identity.Certificates, func(m *iam_pb.CertificateMatch) bool { return certificateEntry(m) == certificate })
}

func (iam *IdentityAccessManagement) lookupByIdentityName(name string) *Identity {
	iam.m.RLock()
	defer iam.m.RUnlock()

	return iam.nameToIdentity[name]
}

// generatePrincipalArn generates an ARN for a user identity
func generatePrincipalArn(identityName string) string {
	// Handle special cases
	switch identityName {
	case AccountAnonymous.Id:
		return "*" // Use universal wildcard for anonymous allowed by bucket policy
	case AccountAdmin.Id:
		return fmt.Sprintf("arn:aws:iam::%s:user/admin", defaultAccountID)
	default:
		return fmt.Sprintf("arn:aws:iam::%s:user/%s", defaultAccountID, identityName)
	}
}

func (iam *IdentityAccessManagement) GetAccountNameById(canonicalId string) string {
	iam.m.RLock()
	defer iam.m.RUnlock()
	if account, ok := iam.accounts[canonicalId]; ok {
		return account.DisplayName
	}
	return ""
}

// GetAccountIdByIdentityName resolves an identity name to the account its
// resources are owned under. Bucket owners recorded outside the S3 API (the
// admin UI, weed shell) name an identity, not an account.
func (iam *IdentityAccessManagement) GetAccountIdByIdentityName(name string) string {
	if identity := iam.lookupByIdentityName(name); identity != nil && identity.Account != nil {
		return identity.Account.Id
	}
	return ""
}

func (iam *IdentityAccessManagement) GetAccountIdByEmail(email string) string {
	iam.m.RLock()
	defer iam.m.RUnlock()
	if account, ok := iam.emailAccount[email]; ok {
		return account.Id
	}
	return ""
}

// IsConfiguredAccountID reports whether id names a configured local identity
// or account — the reserved accounts included — i.e. an owner string that was
// never an OIDC subject. The account of a user that is gone still counts while
// it is loaded.
func (iam *IdentityAccessManagement) IsConfiguredAccountID(id string) bool {
	if iam.IsAccountInUse(id) {
		return true
	}
	iam.m.RLock()
	defer iam.m.RUnlock()
	_, ok := iam.accounts[id]
	return ok
}

// IsAccountInUse reports whether id is a reserved or declared account, or the
// name or account of a loaded identity. A merge keeps the accounts of users
// that are gone; those are not in use.
func (iam *IdentityAccessManagement) IsAccountInUse(id string) bool {
	if id == "" || id == s3_constants.AccountAdminId || id == s3_constants.AccountAnonymousId {
		return true
	}
	iam.m.RLock()
	defer iam.m.RUnlock()
	if _, ok := iam.nameToIdentity[id]; ok {
		return true
	}
	if account, ok := iam.accounts[id]; ok && account.declared {
		return true
	}
	for _, identity := range iam.identities {
		if identity.Account != nil && identity.Account.Id == id {
			return true
		}
	}
	return false
}

func (iam *IdentityAccessManagement) sharesCatalogPrincipal(principal, name string) bool {
	iam.m.RLock()
	defer iam.m.RUnlock()
	return slices.ContainsFunc(iam.identities, func(identity *Identity) bool {
		if identity.Name == name {
			return false
		}
		accountID := ""
		if identity.Account != nil {
			accountID = identity.Account.Id
		}
		return s3tables.IdentityPrincipal(identity.Name, accountID, identity.Actions) == principal
	})
}

func (iam *IdentityAccessManagement) Auth(f http.HandlerFunc, action Action) http.HandlerFunc {
	return iam.authOrPublic(f, action, nil)
}

// authOrPublic is Auth, but asks public about a request whose caller has proved an
// identity that is not allowed it. public returns the request to serve all the same,
// or nil.
func (iam *IdentityAccessManagement) authOrPublic(f http.HandlerFunc, action Action, public func(r *http.Request, identity *Identity, action Action) *http.Request) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		scrubInternalHeaders(r)
		if !iam.isEnabled() {
			errCode := iam.checkUnverifiedSigningRegion(r)
			if errCode == s3err.ErrNone && isRequestPresignedSignatureV4(r) {
				errCode = applyPresignedQueryHeaders(r)
			}
			if errCode == s3err.ErrNone {
				r, errCode = withBodyConditions(r, action)
			}
			if errCode != s3err.ErrNone {
				s3err.WriteErrorResponse(w, r, errCode)
				return
			}
			f(w, r)
			return
		}

		// The handler decides the caller's policies again on the tags of the
		// object it reads if they were decided on tags here.
		ctx, _ := policy_engine.WithObjectTagUse(r.Context())
		r = r.WithContext(ctx)

		// The resolved identity is kept when authN succeeds but authZ denies, so
		// the denied request still audits its requester; a failed authN resolves
		// no identity at all.
		since := iam.inFlightGeneration()
		identity, errCode, _ := iam.authenticateRequestInternal(r)
		var anyone *Identity
		if errCode != s3err.ErrNone {
			anyone = iam.asEveryone(r)
		}
		if errCode == s3err.ErrNone || anyone != nil {
			// The policies cannot be decided without the body.
			var bodyErr s3err.ErrorCode
			if r, bodyErr = withBodyConditions(r, action); bodyErr != s3err.ErrNone {
				errCode, anyone = bodyErr, nil
			}
		}
		if errCode == s3err.ErrNone {
			errCode = iam.authorizeRequest(r, identity, action)
			if errCode == s3err.ErrAccessDenied && public != nil {
				if served := public(r.WithContext(recordIdentityInContext(r, identity)), identity, action); served != nil {
					f(w, served)
					return
				}
			}
		} else if anyone != nil && iam.authorizeRequest(r, anyone, action) == s3err.ErrNone {
			identity, errCode = anyone, s3err.ErrNone
		}
		errCode = iam.refineDenialForBucketName(r, identity, errCode)
		if errCode != s3err.ErrNone {
			glog.V(3).Infof("auth error: %v", errCode)
		}

		iam.handleAuthResult(w, r, identity, errCode, iam.abortWhenRevoked(f, identity, action, since))
	}
}

// AuthPostPolicy is a specialized authentication wrapper for PostPolicy requests.
// It allows requests with multipart/form-data to proceed even if classified as Anonymous,
// because PostPolicy signature verification happens in PostPolicyBucketHandler when auth
// is enabled. This delegation only defers the initial authentication classification; it
// does NOT bypass signature verification for authenticated uploads.
func (iam *IdentityAccessManagement) AuthPostPolicy(f http.HandlerFunc, action Action) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		scrubInternalHeaders(r)
		if !iam.isEnabled() {
			if errCode := iam.checkUnverifiedSigningRegion(r); errCode != s3err.ErrNone {
				s3err.WriteErrorResponse(w, r, errCode)
				return
			}
			f(w, r)
			return
		}

		// Optimization: Use authRequestWithAuthType to avoid re-parsing headers for classification
		identity, errCode, authType := iam.authRequestWithAuthType(r, action)

		// Special handling for PostPolicy: if AccessDenied (likely because Anonymous to private bucket)
		// AND it looks like a PostPolicy request, allow it to proceed to handler for verification.
		if errCode == s3err.ErrAccessDenied || identity == everyone {
			if authType == authTypeAnonymous &&
				r.Method == http.MethodPost &&
				strings.Contains(r.Header.Get("Content-Type"), "multipart/form-data") {

				glog.V(3).Infof("Delegating PostPolicy auth to handler")
				r.Header.Set(s3_constants.AmzAuthType, "PostPolicy")
				f(w, r)
				return
			}
		}

		errCode = iam.refineDenialForBucketName(r, identity, errCode)
		if errCode != s3err.ErrNone {
			glog.V(3).Infof("auth error: %v", errCode)
		}

		iam.handleAuthResult(w, r, identity, errCode, f)
	}
}

// refineDenialForBucketName refines a denial to the answer AWS S3 gives for
// the bucket the request names, when the caller resolved to an identity:
//   - 400 InvalidBucketName when the name breaks the S3 naming rules. The
//     rules are public, so this tells the caller nothing about which buckets
//     exist, and it applies to the anonymous identity too;
//   - 404 NoSuchBucket when the bucket does not exist. The anonymous identity
//     keeps 403, as anonymous object reads mask a missing bucket; a
//     bucket-level PUT (CreateBucket, or configuring a bucket) keeps 403, as
//     AWS answers a refused create; a lookup that fails, or no lookup wired,
//     keeps 403: unknown is never "missing".
//
// Authentication failures (no identity resolved) and every other answer are
// left unchanged.
func (iam *IdentityAccessManagement) refineDenialForBucketName(r *http.Request, identity *Identity, errCode s3err.ErrorCode) s3err.ErrorCode {
	if errCode != s3err.ErrAccessDenied || identity == nil {
		return errCode
	}
	bucket, object := s3_constants.GetBucketAndObject(r)
	if bucket == "" {
		return errCode
	}
	if !isASCIIBucketName(bucket) || s3bucket.VerifyS3BucketName(bucket) != nil {
		return s3err.ErrInvalidBucketName
	}
	if iam.bucketMissing == nil || isAnonymousIdentity(identity) {
		return errCode
	}
	if r.Method == http.MethodPut && (object == "" || object == "/") {
		return errCode
	}
	if iam.bucketMissing(bucket) {
		return s3err.ErrNoSuchBucket
	}
	return errCode
}

// The configured anonymous identity always carries the anonymous name and
// account, so no read of iam.identityAnonymous (and of iam.m) is needed.
func isAnonymousIdentity(identity *Identity) bool {
	return identity.Name == "" || identity.Name == s3_constants.AccountAnonymousId ||
		(identity.Account != nil && identity.Account.Id == s3_constants.AccountAnonymousId)
}

// isASCIIBucketName reports whether name uses only the characters S3 allows
// in a bucket name. VerifyS3BucketName checks with unicode.IsLower and
// unicode.IsNumber, which also accept letters such as 'ü' and digits such as
// '²' that S3 refuses.
func isASCIIBucketName(name string) bool {
	for i := 0; i < len(name); i++ {
		c := name[i]
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '.' || c == '-') {
			return false
		}
	}
	return true
}

// recordIdentityInContext stores the authenticated identity, its name and its
// principal ARN in the request context. An STS session's name is only an opaque
// session subject, so the ARN is what carries the assumed role and session name
// to the audit log, and the identity claim carries the authoritative OIDC
// identity. A JWT-authenticated identity carries no PrincipalArn of its own,
// hence the resolution through buildPrincipalARN.
func recordIdentityInContext(r *http.Request, identity *Identity) context.Context {
	if identity == nil {
		return r.Context()
	}
	ctx := s3_constants.SetIdentityNameInContext(r.Context(), identity.Name)
	ctx = s3_constants.SetPrincipalArnInContext(ctx, buildPrincipalARN(identity, r))
	ctx = s3_constants.SetIdentityClaimInContext(ctx, identity.IdentityClaim)
	// Also store the full identity object for handlers that need it (e.g., ListBuckets)
	// This is especially important for JWT users whose identity is not in the identities list
	return s3_constants.SetIdentityInContext(ctx, identity)
}

func (iam *IdentityAccessManagement) handleAuthResult(w http.ResponseWriter, r *http.Request, identity *Identity, errCode s3err.ErrorCode, f http.HandlerFunc) {
	// Store the authenticated identity in request context (secure, cannot be spoofed)
	// even on the deny path so audit records for rejected requests keep requester attribution
	if identity != nil && identity.Name != "" {
		r = r.WithContext(recordIdentityInContext(r, identity))
	}
	if errCode == s3err.ErrNone {
		f(w, r.WithContext(integration.WithRequestToken(r.Context())))
		return
	}
	s3err.WriteErrorResponse(w, r, errCode)
}

// Wrapper to maintain backward compatibility
func (iam *IdentityAccessManagement) authRequest(r *http.Request, action Action) (*Identity, s3err.ErrorCode) {
	identity, err, _ := iam.authRequestWithAuthType(r, action)
	if err != s3err.ErrNone {
		return nil, err
	}
	return identity, err
}

// check whether the request has valid access keys
// AuthenticateRequest verifies the credentials in the request and returns the identity.
// It bypasses permission checks (authorization).
func (iam *IdentityAccessManagement) AuthenticateRequest(r *http.Request) (*Identity, s3err.ErrorCode) {
	if !iam.isEnabled() {
		return &Identity{
			Name:    "admin",
			Account: &AccountAdmin,
			Actions: []Action{s3_constants.ACTION_ADMIN},
		}, s3err.ErrNone
	}
	ident, err, _ := iam.authenticateRequestInternal(r)
	return ident, err
}

// internalHeaders are canonicalized once: several are not in canonical form,
// and Header.Del would canonicalize them again on every request.
var internalHeaders = func() []string {
	keys := []string{
		s3_constants.SeaweedFSPrincipalHeader,
		s3_constants.SeaweedFSSessionTokenHeader,
		s3_constants.ExtObjectLockModeKey,
		s3_constants.ExtRetentionUntilDateKey,
		s3_constants.ExtLegalHoldKey,
		s3_constants.ExtVersionIdKey,
		s3_constants.SeaweedFSSSEKMSBaseIVHeader,
		s3_constants.SeaweedFSSSES3BaseIVHeader,
		s3_constants.SeaweedFSSSES3KeyDataHeader,
	}
	for i, key := range keys {
		keys[i] = http.CanonicalHeaderKey(key)
	}
	return keys
}()

// scrubInternalHeaders drops internal headers only the server may set, so
// client-supplied values cannot spoof identity claims or reach the handlers'
// internal consumers (putToFiler persists the object-lock and version-id ones
// into authoritative metadata; the SSE ones carry key material between handler
// stages of a request). The server sets them itself after this point.
func scrubInternalHeaders(r *http.Request) {
	for _, key := range internalHeaders {
		delete(r.Header, key)
	}
}

func (iam *IdentityAccessManagement) authenticateRequestInternal(r *http.Request) (*Identity, s3err.ErrorCode, authType) {
	var identity *Identity
	var s3Err s3err.ErrorCode
	var amzAuthType string

	// Clearing them here — the shared entry point for every auth path —
	// prevents privilege escalation via header injection, including through
	// the S3Tables checks reached via AuthSignatureOnly.
	scrubInternalHeaders(r)
	// Deferred so signature verification can still read a client-signed value.
	defer r.Header.Del(s3_constants.AmzAccountId)

	reqAuthType := getRequestAuthType(r)

	switch reqAuthType {
	case authTypeUnknown:
		glog.V(4).Infof("unknown auth type")
		r.Header.Set(s3_constants.AmzAuthType, "Unknown")
		return identity, s3err.ErrAccessDenied, reqAuthType
	case authTypePresignedV2, authTypeSignedV2:
		glog.V(4).Infof("v2 auth type")
		identity, s3Err = iam.isReqAuthenticatedV2(r)
		amzAuthType = "SigV2"
	case authTypeStreamingSigned, authTypeSigned, authTypePresigned:
		glog.V(4).Infof("v4 auth type")
		identity, s3Err = iam.reqSignatureV4Verify(r)
		amzAuthType = "SigV4"
	case authTypeStreamingUnsigned:
		// STREAMING-UNSIGNED-PAYLOAD-TRAILER only describes the body encoding; the
		// request may still be SigV4-signed (header/presigned), JWT-bearer, or fully
		// anonymous. Modern botocore adds a CRC32 trailer to plain PUTs, so an
		// anonymous upload also lands here. Dispatch on whatever credential is present.
		switch {
		case isRequestSignatureV4(r) || isRequestPresignedSignatureV4(r):
			glog.V(4).Infof("unsigned streaming upload, signed request")
			identity, s3Err = iam.reqSignatureV4Verify(r)
			amzAuthType = "SigV4"
		case isRequestJWT(r):
			glog.V(4).Infof("unsigned streaming upload, jwt request")
			if iam.iamIntegration == nil {
				return identity, s3err.ErrNotImplemented, reqAuthType
			}
			identity, s3Err = iam.authenticateJWTWithIAM(r)
			amzAuthType = "Jwt"
		default:
			glog.V(4).Infof("unsigned streaming upload, anonymous request")
			if identity, s3Err, amzAuthType = iam.authenticateUnsigned(r); identity == nil {
				r.Header.Set(s3_constants.AmzAuthType, amzAuthType)
				return identity, s3Err, reqAuthType
			}
		}
	case authTypeJWT:
		glog.V(4).Infof("jwt auth type detected, iamIntegration != nil? %t", iam.iamIntegration != nil)
		r.Header.Set(s3_constants.AmzAuthType, "Jwt")
		if iam.iamIntegration != nil {
			identity, s3Err = iam.authenticateJWTWithIAM(r)
			amzAuthType = "Jwt"
		} else {
			glog.V(2).Infof("IAM integration is nil, returning ErrNotImplemented")
			return identity, s3err.ErrNotImplemented, reqAuthType
		}
	case authTypeAnonymous:
		if identity, s3Err, amzAuthType = iam.authenticateUnsigned(r); identity == nil {
			r.Header.Set(s3_constants.AmzAuthType, amzAuthType)
			return identity, s3Err, reqAuthType
		}
	default:
		return identity, s3err.ErrNotImplemented, reqAuthType
	}

	if len(amzAuthType) > 0 {
		r.Header.Set(s3_constants.AmzAuthType, amzAuthType)
	}

	return identity, s3Err, reqAuthType
}

// isBucketListingRequest reports whether the request lists bucket contents:
// the ACTION_LIST routes, and ListMultipartUploads (GET ?uploads), which the
// router registers under ACTION_READ without an object-path constraint.
// GET /bucket/key?uploads therefore also reaches the listing handler. Route
// vars are used so a prefix promoted into the authorization object does not
// hide the bucket-level shape.
func isBucketListingRequest(r *http.Request, action Action) bool {
	if action == s3_constants.ACTION_LIST {
		return true
	}
	if r.Method != http.MethodGet || r.URL == nil || !r.URL.Query().Has("uploads") {
		return false
	}
	_, object := s3_constants.GetBucketAndObject(r)
	return object == "" || object == "/"
}

// addListingConditions adds the condition keys of a listing to those of r if it
// is one. Other handlers ignore these parameters, which then must not satisfy a
// policy.
func addListingConditions(conditions map[string][]string, r *http.Request, action Action) {
	if isBucketListingRequest(r, action) {
		for key, value := range bucketListingConditions(r, "") {
			conditions[key] = []string{value}
		}
	}
}

// multipartListingAction returns the scoped action for a request the router
// sends to ListObjectPartsHandler or ListMultipartUploadsHandler, or "" for
// any other request. It follows the route order in s3api_server.go and reads
// the object from the route vars, so a ?prefix promoted into the
// authorization object, or extra subresource parameters such as ?policy, do
// not change which operation the grant has to name.
func multipartListingAction(r *http.Request, action Action) Action {
	if action != s3_constants.ACTION_READ || r == nil || r.Method != http.MethodGet || r.URL == nil {
		return ""
	}
	query := r.URL.Query()
	_, object := s3_constants.GetBucketAndObject(r)
	if object != "" && object != "/" && query.Has("uploadId") {
		if query.Has("part") {
			return ""
		}
		return s3_constants.ACTION_LIST_PARTS
	}
	if query.Has("uploads") {
		return s3_constants.ACTION_LIST_MULTIPART_UPLOADS
	}
	return ""
}

// authRequestWithAuthType authenticates and then authorizes a request for a given action.
func (iam *IdentityAccessManagement) authRequestWithAuthType(r *http.Request, action Action) (*Identity, s3err.ErrorCode, authType) {
	identity, s3Err, reqAuthType := iam.authenticateRequestInternal(r)
	if s3Err != s3err.ErrNone {
		if anyone := iam.ifAllowedToEveryone(r, action); anyone != nil {
			return anyone, s3err.ErrNone, reqAuthType
		}
		return identity, s3Err, reqAuthType
	}
	return identity, iam.authorizeRequest(r, identity, action), reqAuthType
}

// authorizeRequest decides whether an authenticated identity may perform action
// on the request's bucket and object. A request in flight is checked with it
// again when its access changes.
func (iam *IdentityAccessManagement) authorizeRequest(r *http.Request, identity *Identity, action Action) s3err.ErrorCode {
	if action == decidedByHandler {
		return s3err.ErrNone
	}
	bucket, object := s3_constants.GetBucketAndObject(r)
	// The signature was verified on the original request; evaluate policies
	// against the effective PUT ACL, including signed query parameters hoisted
	// by presigners.
	originalRequest := r
	r, s3Err := putObjectACLPolicyRequest(r, action, bucket, object)
	if s3Err != s3err.ErrNone {
		return s3Err
	}
	if action == s3_constants.ACTION_LIST && bucket == "" {
		// As bucketVisibleToIdentity does for each bucket.
		r = objectKeyPolicyRequest(r, http.MethodGet, "", "", "")
	}
	prefix := s3_constants.GetPrefix(r)

	// For bucket listings, use prefix for permission checking if available:
	// the aws cli, s3api, and boto3 carry the key scope in ?prefix= rather
	// than the URL path. Other actions must not promote it — a bucket-level
	// request has no object, and a promoted prefix would let an object-scoped
	// grant (e.g. Write:bucket/*) authorize bucket-subresource operations
	// like ?versioning or ?lifecycle as if they were object writes.
	if isBucketListingRequest(r, action) && (object == "" || object == "/") && prefix != "" {
		object = prefix
	}

	// Batch DeleteObjects keys arrive in the body, not the URL: a bucket-level check
	// here can't match object-scoped policies. DeleteMultipleObjectsHandler authorizes
	// each key via AuthorizeObjectDelete.
	if action == s3_constants.ACTION_WRITE && r.Method == http.MethodPost &&
		object == "" && r.URL.Query().Has("delete") {
		r.Header.Set(s3_constants.AmzAccountId, identity.Account.Id)
		return s3err.ErrNone
	}
	if !(action == s3_constants.ACTION_LIST && bucket == "") && !identity.allowsPermissionBoundary(r, action, bucket, object) {
		return s3err.ErrAccessDenied
	}

	// For ListBuckets, authorization is performed in the handler by iterating
	// through buckets and checking permissions for each. Skip the global check here.
	policyAllows := false

	if action == s3_constants.ACTION_LIST && bucket == "" &&
		(identity.Name != s3_constants.AccountAnonymousId || identity.hasListAction()) {
		// ListBuckets operation - authorization handled per-bucket in the handler.
		// For authenticated users this is always deferred to the handler. For the
		// anonymous identity we only defer when it actually carries a List action
		// (e.g. "List:prefix-*"); otherwise fall through to the global check so
		// an anonymous caller with no permissions is rejected outright rather
		// than receiving an empty ListAllMyBuckets result.
	} else {
		// First check bucket policy if one exists
		// Bucket policies can grant or deny access to specific users/principals
		// Following AWS semantics:
		// - Explicit DENY in bucket policy → immediate rejection
		// - Explicit ALLOW in bucket policy → grant access (bypass IAM checks)
		// - No policy or indeterminate → fall through to IAM checks
		if iam.policyEngine != nil && bucket != "" {
			principal := buildPrincipalARN(identity, r)
			// Phase 1: Evaluate bucket policy without object entry.
			// Tag-based conditions (s3:ExistingObjectTag) are re-checked by handlers
			// after fetching the entry, which is the Phase 2 check.
			var claims map[string]interface{}
			if identity != nil {
				claims = identity.Claims
			}
			// Bucket listings are bucket-level; the prefix promoted into
			// object (for the legacy CanDo path) must not scope the resource
			// ARN. Prefix is matched via the s3:prefix Condition.
			policyObject := object
			if isBucketListingRequest(r, action) {
				policyObject = ""
			}
			if errCode := iam.loadBucketPolicy(bucket); errCode != s3err.ErrNone {
				return errCode
			}
			policyReq, allowed, evaluated, err := iam.evaluateBucketPolicy(bucket, policyObject, string(action), principal, r, claims)
			r = policyReq

			if err != nil {
				// SECURITY: Fail-close on policy evaluation errors
				// If we can't evaluate the policy, deny access rather than falling through to IAM
				glog.Errorf("Error evaluating bucket policy for %s/%s: %v - denying access", bucket, object, err)
				return s3err.ErrAccessDenied
			} else if evaluated {
				// A bucket policy exists and was evaluated with a matching statement
				if allowed {
					glog.V(3).Infof("Bucket policy allows %s to %s on %s/%s (bypassing IAM)", identity.Name, action, bucket, object)
					policyAllows = true
				} else if !iam.policyEngine.repairs(identity, action, bucket) {
					// Policy explicitly denies this action - deny access immediately
					// Note: Explicit Deny in bucket policy overrides all other permissions
					glog.V(3).Infof("Bucket policy explicitly denies %s to %s on %s/%s", identity.Name, action, bucket, object)
					return s3err.ErrAccessDenied
				}
			}
			// If not evaluated (no policy or no matching statements), fall through to IAM/identity checks
		}

		tagObject := object
		if isBucketListingRequest(r, action) {
			tagObject = ""
		}
		if errCode := iam.decideOnObjectTags(r, bucket, tagObject, func(r *http.Request) s3err.ErrorCode {
			return iam.decideIdentity(r, identity, action, bucket, object, policyAllows)
		}); errCode != s3err.ErrNone {
			return errCode
		}
		if action == s3_constants.ACTION_WRITE && len(policy_engine.RequestObjectTags(r)) > 0 {
			if errCode := iam.authorizeUploadTags(r, identity, bucket, object); errCode != s3err.ErrNone {
				return errCode
			}
		}
	}

	originalRequest.Header.Set(s3_constants.AmzAccountId, identity.Account.Id)

	return s3err.ErrNone

}

// AuthSignatureOnly performs only signature verification without any authorization checks.
// This is used for IAM API operations where authorization is handled separately based on
// the specific IAM action (e.g., self-service vs admin operations). It delegates to
// authenticateRequestInternal so the internal-IAM-header stripping and the auth-type
// dispatch stay in one place — any future fix applied there automatically covers
// S3Tables, UnifiedPostHandler, and the other AuthSignatureOnly callers.
// Returns the authenticated identity and any signature verification error.
func (iam *IdentityAccessManagement) AuthSignatureOnly(r *http.Request) (*Identity, s3err.ErrorCode) {
	identity, s3Err, _ := iam.authenticateRequestInternal(r)
	if s3Err != s3err.ErrNone {
		return identity, s3Err
	}

	// Set account ID header for downstream handlers
	if identity != nil && identity.Account != nil {
		r.Header.Set(s3_constants.AmzAccountId, identity.Account.Id)
	}

	return identity, s3err.ErrNone
}

func (identity *Identity) CanDo(action Action, bucket string, objectKey string) bool {
	if identity == nil {
		return false
	}
	if !identity.allowsPermissionBoundary(nil, action, bucket, objectKey) {
		return false
	}
	if slices.Contains(identity.Actions, s3_constants.ACTION_ADMIN) {
		return true
	}
	for _, a := range identity.Actions {
		// Case where the Resource provided is
		// 	"Resource": [
		//		"arn:aws:s3:::*"
		//	]
		if a == action {
			return true
		}
	}
	// Intelligent path concatenation to avoid double slashes
	fullPath := bucket
	if objectKey != "" && !strings.HasPrefix(objectKey, "/") {
		fullPath += "/"
	}
	fullPath += objectKey

	if bucket == "" {
		glog.V(3).Infof("identity %s is not allowed to perform action %s on %s -- bucket is empty", identity.Name, action, "/"+strings.TrimPrefix(objectKey, "/"))
		return false
	}
	glog.V(3).Infof("checking if %s can perform %s on bucket '%s'", identity.Name, action, fullPath)

	target := string(action) + ":" + fullPath
	adminTarget := s3_constants.ACTION_ADMIN + ":" + fullPath
	limitedByBucket := string(action) + ":" + bucket
	adminLimitedByBucket := s3_constants.ACTION_ADMIN + ":" + bucket

	for _, a := range identity.Actions {
		act := string(a)
		// What is not a bucket is named by its ARN here, such as the target of
		// an IAM action. A pattern for bucket names like "a*" is not about it.
		if name, buckets, scoped := strings.Cut(act, ":"); scoped && buckets != "*" && !strings.HasPrefix(string(action), name+":") &&
			strings.HasPrefix(bucket, "arn:") && !strings.HasPrefix(buckets, "arn:") {
			continue
		}
		if strings.ContainsAny(act, "*?") {
			// Pattern has wildcards - use smart matching
			if wildcard.MatchesWildcard(act, target) {
				return true
			}
			if wildcard.MatchesWildcard(act, adminTarget) {
				return true
			}
		} else {
			// No wildcards - exact match only
			if act == limitedByBucket {
				return true
			}
			if act == adminLimitedByBucket {
				return true
			}
		}
	}
	//log error
	glog.V(3).Infof("identity %s is not allowed to perform action %s on %s", identity.Name, action, bucket+"/"+objectKey)
	return false
}

func (identity *Identity) allowsPermissionBoundary(r *http.Request, action Action, bucket string, objectKey string) bool {
	if identity == nil {
		return false
	}
	if len(identity.permissionBoundary) == 0 {
		return true
	}
	boundary := &Identity{Actions: identity.permissionBoundary}
	if boundary.CanDo(action, bucket, objectKey) {
		return true
	}
	listing := multipartListingAction(r, action)
	return listing != "" && boundary.CanDo(listing, bucket, objectKey)
}

// hasListAction reports whether the identity carries any List-scoped legacy
// action (e.g. "List", "List:*", "List:prefix-*") or has administrative
// privileges. Used to decide whether a ListBuckets request from an anonymous
// identity should be deferred to the per-bucket check in the handler or
// denied at the global auth layer.
func (identity *Identity) hasListAction() bool {
	if identity == nil {
		return false
	}
	if identity.isAdmin() {
		return true
	}
	listPrefix := string(s3_constants.ACTION_LIST)
	listPrefixWithColon := listPrefix + ":"
	for _, a := range identity.Actions {
		act := string(a)
		if act == listPrefix || strings.HasPrefix(act, listPrefixWithColon) {
			return true
		}
	}
	return false
}

func (identity *Identity) isAdmin() bool {
	if identity == nil {
		return false
	}
	if len(identity.permissionBoundary) > 0 && !slices.Contains(identity.permissionBoundary, s3_constants.ACTION_ADMIN) {
		return false
	}
	return slices.Contains(identity.Actions, s3_constants.ACTION_ADMIN)
}

// buildPrincipalARN builds an ARN for an identity to use in bucket policy evaluation
// It first checks if a principal ARN was set by JWT authentication in request headers
func buildPrincipalARN(identity *Identity, r *http.Request) string {
	// Check if principal ARN was already set by JWT authentication
	if r != nil {
		if principalARN := r.Header.Get(s3_constants.SeaweedFSPrincipalHeader); principalARN != "" {
			glog.V(4).Infof("buildPrincipalARN: Using principal ARN from header: %s", principalARN)
			return principalARN
		}
	}

	if identity == nil {
		return "*" // Anonymous
	}

	// Priority 1: Use principal ARN if explicitly set (from STS JWT or IAM user)
	if identity.PrincipalArn != "" {
		return identity.PrincipalArn
	}

	// Priority 2: Check if this is the anonymous user identity (authenticated as anonymous)
	// S3 policies expect Principal: "*" for anonymous access
	if identity.Name == s3_constants.AccountAnonymousId ||
		(identity.Account != nil && identity.Account.Id == s3_constants.AccountAnonymousId) {
		return "*" // Anonymous user
	}

	// Build an AWS-compatible principal ARN
	// Format: arn:aws:iam::account-id:user/user-name
	accountID := defaultAccountID // Default account ID
	if identity.Account != nil && identity.Account.Id != "" {
		accountID = identity.Account.Id
	}

	userName := identity.Name
	if userName == "" {
		userName = "unknown"
	}

	return fmt.Sprintf("arn:aws:iam::%s:user/%s", accountID, userName)
}

// GetCredentialManager returns the credential manager instance
func (iam *IdentityAccessManagement) GetCredentialManager() *credential.CredentialManager {
	return iam.credentialManager
}

// SetCredentialManagerForTest replaces the credential manager. Only intended
// for use in tests that need to inject a pre-configured in-memory store.
func (iam *IdentityAccessManagement) SetCredentialManagerForTest(cm *credential.CredentialManager) {
	iam.credentialManager = cm
}

type managedPolicyLoader interface {
	LoadManagedPolicies(ctx context.Context) ([]*iam_pb.Policy, error)
}

type inlinePolicyLoader interface {
	LoadInlinePolicies(ctx context.Context) (map[string]map[string]policy_engine.PolicyDocument, error)
}

type groupInlinePolicyLoader interface {
	LoadGroupInlinePolicies(ctx context.Context) (map[string]map[string]policy_engine.PolicyDocument, error)
}

func inlinePolicyRuntimeName(userName, policyName string) string {
	return "__inline_policy__/" + userName + "/" + policyName
}

func inlineGroupPolicyRuntimeName(groupName, policyName string) string {
	return "__inline_group_policy__/" + groupName + "/" + policyName
}

func mergePoliciesIntoConfiguration(config *iam_pb.S3ApiConfiguration, policies []*iam_pb.Policy) {
	if len(policies) == 0 {
		return
	}

	existingPolicies := make(map[string]int, len(config.Policies))
	for idx, policy := range config.Policies {
		if policy == nil || policy.Name == "" {
			continue
		}
		existingPolicies[policy.Name] = idx
	}

	for _, policy := range policies {
		if policy == nil || policy.Name == "" {
			continue
		}
		policyCopy := &iam_pb.Policy{Name: policy.Name, Content: policy.Content}
		if existingIdx, found := existingPolicies[policy.Name]; found {
			config.Policies[existingIdx] = policyCopy
			continue
		}

		config.Policies = append(config.Policies, policyCopy)
		existingPolicies[policy.Name] = len(config.Policies) - 1
	}
}

func appendUniquePolicyName(policyNames []string, policyName string) []string {
	for _, existingPolicyName := range policyNames {
		if existingPolicyName == policyName {
			return policyNames
		}
	}
	return append(policyNames, policyName)
}

func (iam *IdentityAccessManagement) loadManagedPoliciesForRuntime(ctx context.Context) ([]*iam_pb.Policy, error) {
	store := iam.credentialManager.GetStore()
	if store == nil {
		return nil, nil
	}

	if loader, ok := store.(managedPolicyLoader); ok {
		return loader.LoadManagedPolicies(ctx)
	}

	policies, err := iam.credentialManager.GetPolicies(ctx)
	if err != nil {
		return nil, err
	}

	managedPolicies := make([]*iam_pb.Policy, 0, len(policies))
	for name, policyDocument := range policies {
		content, err := json.Marshal(policyDocument)
		if err != nil {
			return nil, fmt.Errorf("failed to marshal policy %q: %w", name, err)
		}

		managedPolicies = append(managedPolicies, &iam_pb.Policy{
			Name:    name,
			Content: string(content),
		})
	}

	return managedPolicies, nil
}

func (iam *IdentityAccessManagement) hydrateRuntimePolicies(ctx context.Context, config *iam_pb.S3ApiConfiguration) error {
	if iam.credentialManager == nil || config == nil {
		return nil
	}

	managedPolicies, err := iam.loadManagedPoliciesForRuntime(ctx)
	if err != nil {
		return fmt.Errorf("failed to load managed policies for runtime: %w", err)
	}
	mergePoliciesIntoConfiguration(config, managedPolicies)

	store := iam.credentialManager.GetStore()
	if store == nil {
		return nil
	}

	inlinePolicies := make([]*iam_pb.Policy, 0)

	if inlineLoader, ok := store.(inlinePolicyLoader); ok {
		inlinePoliciesByUser, err := inlineLoader.LoadInlinePolicies(ctx)
		if err != nil {
			return fmt.Errorf("failed to load inline policies for runtime: %w", err)
		}
		if len(inlinePoliciesByUser) > 0 {
			identityByName := make(map[string]*iam_pb.Identity, len(config.Identities))
			for _, identity := range config.Identities {
				identityByName[identity.Name] = identity
			}

			for userName, userPolicies := range inlinePoliciesByUser {
				identity, found := identityByName[userName]
				if !found {
					continue
				}

				for policyName, policyDocument := range userPolicies {
					content, err := json.Marshal(policyDocument)
					if err != nil {
						return fmt.Errorf("failed to marshal inline policy %q for user %q: %w", policyName, userName, err)
					}

					runtimePolicyName := inlinePolicyRuntimeName(userName, policyName)
					inlinePolicies = append(inlinePolicies, &iam_pb.Policy{
						Name:    runtimePolicyName,
						Content: string(content),
					})
					identity.PolicyNames = appendUniquePolicyName(identity.PolicyNames, runtimePolicyName)
				}
			}
		}
	}

	if groupLoader, ok := store.(groupInlinePolicyLoader); ok {
		groupPoliciesByName, err := groupLoader.LoadGroupInlinePolicies(ctx)
		if err != nil {
			return fmt.Errorf("failed to load group inline policies for runtime: %w", err)
		}
		if len(groupPoliciesByName) > 0 {
			groupByName := make(map[string]*iam_pb.Group, len(config.Groups))
			for _, group := range config.Groups {
				groupByName[group.Name] = group
			}

			for groupName, groupPolicies := range groupPoliciesByName {
				group, found := groupByName[groupName]
				if !found {
					continue
				}

				for policyName, policyDocument := range groupPolicies {
					content, err := json.Marshal(policyDocument)
					if err != nil {
						return fmt.Errorf("failed to marshal inline policy %q for group %q: %w", policyName, groupName, err)
					}

					runtimePolicyName := inlineGroupPolicyRuntimeName(groupName, policyName)
					inlinePolicies = append(inlinePolicies, &iam_pb.Policy{
						Name:    runtimePolicyName,
						Content: string(content),
					})
					group.PolicyNames = appendUniquePolicyName(group.PolicyNames, runtimePolicyName)
				}
			}
		}
	}

	mergePoliciesIntoConfiguration(config, inlinePolicies)
	return nil
}

func (iam *IdentityAccessManagement) syncRuntimePoliciesToIAMManager(ctx context.Context, policies []*iam_pb.Policy, static map[string]*iam_pb.Policy) error {
	if iam == nil || iam.iamIntegration == nil {
		return nil
	}

	provider, ok := iam.iamIntegration.(IAMManagerProvider)
	if !ok {
		return nil
	}

	manager := provider.GetIAMManager()
	if manager == nil {
		return nil
	}

	return manager.SyncRuntimePolicies(ctx, policies, static)
}

// storeStaticPolicies makes up for a filer that did not answer when the -iam.config file was read.
func (iam *IdentityAccessManagement) storeStaticPolicies() error {
	iam.m.RLock()
	integration := iam.iamIntegration
	iam.m.RUnlock()
	if provider, ok := integration.(IAMManagerProvider); ok {
		if manager := provider.GetIAMManager(); manager != nil {
			return manager.StoreStaticPolicies(context.Background())
		}
	}
	return nil
}

// resyncIAMManagerPolicies pushes the current policy set into the advanced IAM
// manager's engine. SyncRuntimePolicies treats its argument as the full desired
// state, so callers must not pass snapshots captured earlier: two updates that
// mutate iam.policies in order could otherwise apply their snapshots in the
// opposite order and resurrect a deleted policy or drop a new one. Instead this
// serializes on iamManagerSyncMu and reads iam.policies fresh, so whatever the
// map holds when the last caller runs becomes the manager's state. Call it after
// the iam.policies mutation has been committed (lock released).
func (iam *IdentityAccessManagement) resyncIAMManagerPolicies() {
	if iam == nil {
		return
	}
	iam.iamManagerSyncMu.Lock()
	defer iam.iamManagerSyncMu.Unlock()
	iam.m.RLock()
	policies := iam.collectPoliciesLocked()
	static := iam.staticPolicies
	iam.m.RUnlock()
	if err := iam.syncRuntimePoliciesToIAMManager(context.Background(), policies, static); err != nil {
		glog.Warningf("Failed to sync runtime policies to IAM Manager: %v", err)
	}
	iam.revalidateInFlight()
}

// PruneBucketFromConfiguration removes any identity actions scoped to the given
// bucket (e.g. "Read:bucket", "Write:bucket/prefix") from the persisted S3 IAM
// configuration. Returns true if any identity was updated.
func (iam *IdentityAccessManagement) PruneBucketFromConfiguration(ctx context.Context, bucket string) (bool, error) {
	if iam == nil || iam.credentialManager == nil || bucket == "" {
		return false, nil
	}
	// In-memory identities refresh via the filer metadata subscription
	// (onIamConfigChange), which fans the update out to every S3 server.
	return iam.credentialManager.RemoveBucketFromUsers(ctx, bucket)
}

// LoadS3ApiConfigurationFromCredentialManager loads configuration using the credential manager
func (iam *IdentityAccessManagement) LoadS3ApiConfigurationFromCredentialManager() error {
	iam.reloadMu.Lock()
	defer iam.reloadMu.Unlock()
	glog.V(1).Infof("Loading S3 API configuration from credential manager")

	s3ApiConfiguration, err := iam.credentialManager.LoadConfiguration(context.Background())
	var unreadable *credential.UnreadableIdentitiesError
	if errors.As(err, &unreadable) || len(s3ApiConfiguration.GetIdentities()) > 0 {
		// The store has identities, also when they do not load.
		iam.EnableAuthEnforcement()
	}
	if err != nil {
		glog.Errorf("Failed to load configuration from credential manager: %v", err)
		// An identity in use stays while its file is rewritten: one that was pushed has the
		// name of its file, and one of the last load is in a file that was readable then.
		if unreadable == nil || slices.ContainsFunc(unreadable.Files, func(file string) bool {
			name := strings.TrimSuffix(file, ".json")
			isIt := func(ident *iam_pb.Identity) bool { return ident.Name == name }
			return iam.lookupByIdentityName(name) != nil && !iam.IsStaticIdentity(name) && !slices.ContainsFunc(s3ApiConfiguration.Identities, isIt) ||
				!iam.storeUnread.Load() && !slices.Contains(iam.unreadableFiles, file)
		}) {
			return fmt.Errorf("failed to load configuration from credential manager: %w", err)
		}
		glog.Warningf("loading the IAM configuration without %v", unreadable.Files)
	}

	glog.V(2).Infof("Credential manager returned %d identities and %d accounts",
		len(s3ApiConfiguration.Identities), len(s3ApiConfiguration.Accounts))

	if err := iam.hydrateRuntimePolicies(context.Background(), s3ApiConfiguration); err != nil {
		glog.Errorf("Failed to hydrate runtime IAM policies: %v", err)
		return err
	}
	iam.m.Lock()
	iam.reportShadowedPoliciesLocked(s3ApiConfiguration.Policies)
	iam.m.Unlock()

	// Install the loaded config into iam.policies first, then resync the advanced
	// IAM manager from that committed map. Syncing before the load would leave a
	// window where the manager holds policies the map doesn't, which a concurrent
	// resync (e.g. SetIAMIntegration or a runtime PutPolicy) would then clobber.
	if err := iam.loadS3ApiConfiguration(s3ApiConfiguration); err != nil {
		glog.Errorf("Failed to load S3 API configuration: %v", err)
		return err
	}
	iam.unreadableFiles = nil
	if unreadable != nil {
		iam.unreadableFiles = unreadable.Files
	}
	iam.storeUnread.Store(false)
	iam.resyncIAMManagerPolicies()

	glog.V(1).Infof("Successfully loaded S3 API configuration from credential manager")
	return nil
}

// initializeKMSFromConfig loads the optional "kms" block of the JSON identities file. A file
// without one drops the providers, so a reload that took the block out turns SSE-KMS off.
func (iam *IdentityAccessManagement) initializeKMSFromConfig(configContent []byte) error {
	var m map[string]any
	if err := json.Unmarshal(configContent, &m); err != nil {
		// encoding/json's errors quote what they reject, which can be key material. protojson
		// skips the values of keys it doesn't know without reading their numbers, so after it
		// accepted the file this is one out of float64 range.
		var typeErr *json.UnmarshalTypeError
		if errors.As(err, &typeErr) && typeErr.Type.Kind() == reflect.Float64 {
			return errors.New("failed to parse S3 config: a number in it is out of float64 range")
		}
		return errors.New("failed to parse S3 config")
	}
	return kms.LoadKMSFromConfig(m["kms"])
}

// SetIAMIntegration sets the IAM integration for advanced authentication and authorization.
//
// This does NOT flip isAuthEnabled on its own. The advanced IAM machinery is
// initialised unconditionally when EnableIam is set (mini's default), even
// without an IAM config file, so that the embedded IAM API and OIDC-provider
// subscribe paths have somewhere to plug in. In that mode there are no roles,
// providers or identities yet, so the legacy "no credentials = allow all"
// startup behavior must be preserved — otherwise `docker run seaweedfs` (which
// starts `weed mini` with no config) rejects every anonymous request.
//
// Callers that genuinely require authentication enforcement — an explicit
// -s3.iam.config file, or identities loaded from file/filer/env — flip
// isAuthEnabled themselves via EnableAuthEnforcement / updateAuthenticationState.
func (iam *IdentityAccessManagement) SetIAMIntegration(integration *S3IAMIntegration) {
	iam.m.Lock()
	iam.iamIntegration = integration
	if integration != nil && integration.iamManager != nil {
		// The store may have been loaded before the -iam.config policies are known.
		stored := slices.DeleteFunc(iam.collectPoliciesLocked(), func(policy *iam_pb.Policy) bool {
			return iam.staticPolicies[policy.Name] != nil
		})
		iam.setStaticPoliciesLocked(iam.filePolicies, integration.iamManager.StaticPolicies())
		iam.reportShadowedPoliciesLocked(stored)
		iam.rebuildIAMPolicyEngineLocked()
		iam.recheckAdminActionsLocked()
		if integration.stsService != nil {
			integration.stsService.SetLocalUsers(func(name string) bool {
				// Any name can be one before the store was read.
				return iam.storeUnread.Load() || iam.lookupByIdentityName(name) != nil
			})
		}
	}
	iam.m.Unlock()
	// Config loaded before the integration was attached skipped the policy sync
	// (syncRuntimePoliciesToIAMManager no-ops while iamIntegration is nil), so
	// flush the policies already in memory into the manager's engine now. This
	// covers either startup ordering: if the load won the race the policies are
	// here to push; if SetIAMIntegration won, the load's own resync runs next.
	iam.resyncIAMManagerPolicies()
	if err := iam.storeStaticPolicies(); err != nil {
		iam.scheduleReload("the policies of the config file are not stored")
	}
}

// EnableAuthEnforcement turns on the auth-required mode unconditionally. Use
// from setup paths that have evidence the operator intends to enforce auth
// (explicit -s3.iam.config file, etc.) even before any identities are loaded.
func (iam *IdentityAccessManagement) EnableAuthEnforcement() {
	iam.m.Lock()
	defer iam.m.Unlock()
	if !iam.isAuthEnabled {
		iam.isAuthEnabled = true
		hasAnyIdentity.Store(true)
	}
}

// authenticateJWTWithIAM authenticates JWT tokens using the IAM integration
func (iam *IdentityAccessManagement) authenticateJWTWithIAM(r *http.Request) (*Identity, s3err.ErrorCode) {
	ctx := r.Context()

	// Use IAM integration to authenticate JWT
	iamIdentity, errCode := iam.iamIntegration.AuthenticateJWT(ctx, r)
	if errCode != s3err.ErrNone {
		return nil, errCode
	}

	// Convert IAMIdentity to existing Identity structure
	identity := &Identity{
		Name:          iamIdentity.Name,
		Account:       iamIdentity.Account,
		Actions:       []Action{}, // Empty - authorization handled by policy engine
		PolicyNames:   iamIdentity.PolicyNames,
		Claims:        iamIdentity.Claims,
		IdentityClaim: iamIdentity.IdentityClaim,
	}
	subject, _ := iamIdentity.Claims["sub"].(string)
	issuers, _ := iamIdentity.Claims["seaweed:oidc-issuers"].(string)
	if s3tables.IsLegacyOwner(subject, identity.Name, &s3tables.PolicyContext{
		TrustedIssuers:   strings.Fields(issuers),
		IsLocalAccountID: iam.IsConfiguredAccountID,
	}) {
		identity.formerOwnerID = subject
	}

	// Store session info in request headers for later authorization
	r.Header.Set(s3_constants.SeaweedFSSessionTokenHeader, iamIdentity.SessionToken)
	r.Header.Set(s3_constants.SeaweedFSPrincipalHeader, iamIdentity.Principal)

	return identity, s3err.ErrNone
}

// IAM authorization path type constants
// iamAuthPath represents the type of IAM authorization path
type iamAuthPath string

// IAM authorization path constants
const (
	iamAuthPathJWT       iamAuthPath = "jwt"
	iamAuthPathSTS_V4    iamAuthPath = "sts_v4"
	iamAuthPathStatic_V4 iamAuthPath = "static_v4"
	iamAuthPathNone      iamAuthPath = "none"
)

// determineIAMAuthPath determines the IAM authorization path based on available tokens and principals
func determineIAMAuthPath(sessionToken, principal, principalArn string) iamAuthPath {
	if sessionToken != "" && principal != "" {
		return iamAuthPathJWT
	} else if sessionToken != "" && principalArn != "" {
		return iamAuthPathSTS_V4
	} else if principalArn != "" {
		return iamAuthPathStatic_V4
	}
	return iamAuthPathNone
}

// attachedIAMPolicyResult is the tri-state outcome of evaluating an identity's
// attached IAM policies: explicit Allow, explicit Deny, or no match.
type attachedIAMPolicyResult int

const (
	attachedIAMPolicyNoMatch attachedIAMPolicyResult = iota
	attachedIAMPolicyAllow
	attachedIAMPolicyDeny
)

// evaluateAttachedIAMPolicies evaluates the identity's own and group attached
// IAM policies and reports whether they explicitly allow, deny, or do not
// match the action.
func (iam *IdentityAccessManagement) evaluateAttachedIAMPolicies(r *http.Request, identity *Identity, action Action, bucket, object string) attachedIAMPolicyResult {
	if identity == nil {
		return attachedIAMPolicyNoMatch
	}

	iam.m.RLock()
	engine := iam.iamPolicyEngine
	groupNames := iam.groupNamesLocked(identity)
	// Snapshot group policy names to avoid holding the lock during evaluation.
	// We copy the needed data since PutGroup/RemoveGroup mutate iam.groups in-place.
	var groupPolicies [][]string
	for _, gName := range groupNames {
		g, ok := iam.groups[gName]
		if !ok || g.Disabled {
			continue
		}
		policyNames := make([]string, len(g.PolicyNames))
		copy(policyNames, g.PolicyNames)
		groupPolicies = append(groupPolicies, policyNames)
	}
	iam.m.RUnlock()

	// Collect all policy names: user policies + group policies
	if len(identity.PolicyNames) == 0 && len(groupPolicies) == 0 {
		return attachedIAMPolicyNoMatch
	}

	if engine == nil {
		return attachedIAMPolicyNoMatch
	}

	// Bucket listings are bucket-level; the prefix promoted into object (for
	// the legacy CanDo path) must not scope the resource ARN or the resolved
	// action (e.g. ListBucketVersions on ?versions). Prefix is matched via
	// s3:prefix.
	resourceObject := object
	if isBucketListingRequest(r, action) {
		resourceObject = ""
	}
	s3Action, resource := resolveS3AuthTarget(action, bucket, resourceObject, r)
	principal := buildPrincipalARN(identity, r)
	explicitAllow := false
	conditions := engine.ExtractConditionValuesFromRequest(r)
	addListingConditions(conditions, r, action)
	maps.Copy(conditions, conditionalWriteKeys(r, s3Action))
	if iam.policyEngine != nil {
		addUploadConditions(conditions, r, s3Action, bucket, object, iam.policyEngine.UploadConditions)
	}
	for key, values := range vectorIAMConditions(r) {
		conditions[key] = values
	}
	for k, v := range principalVariables(principal, identity.Claims) {
		conditions[k] = v
	}

	evalArgs := &policy_engine.PolicyEvaluationArgs{
		Action:     s3Action,
		Resource:   resource,
		Principal:  principal,
		Conditions: conditions,
		Claims:     identity.Claims,
	}
	evalArgs.SessionOwners, _ = identity.Claims[s3_constants.SessionOwnersClaim].([]string)
	evalArgs.OriginalGrantConditions = policy_engine.OriginalGrantConditionsFromRequest(r)
	evalArgs.ObjectEntry, _ = policy_engine.ExistingObjectTags(r.Context())
	evalArgs.ObjectTagUse = func() { policy_engine.NoteObjectTagUse(r.Context()) }

	// Evaluate user's own policies
	for _, policyName := range identity.PolicyNames {
		result := engine.EvaluatePolicy(policyName, evalArgs)
		if result == policy_engine.PolicyResultDeny {
			return attachedIAMPolicyDeny
		}
		if result == policy_engine.PolicyResultAllow {
			explicitAllow = true
		}
	}

	// Evaluate policies from user's groups
	for _, policyNames := range groupPolicies {
		for _, policyName := range policyNames {
			result := engine.EvaluatePolicy(policyName, evalArgs)
			if result == policy_engine.PolicyResultDeny {
				return attachedIAMPolicyDeny
			}
			if result == policy_engine.PolicyResultAllow {
				explicitAllow = true
			}
		}
	}

	if explicitAllow {
		return attachedIAMPolicyAllow
	}
	return attachedIAMPolicyNoMatch
}

// evaluateIAMPolicies is a bool projection of evaluateAttachedIAMPolicies for
// callers that only need the allow outcome.
func (iam *IdentityAccessManagement) evaluateIAMPolicies(r *http.Request, identity *Identity, action Action, bucket, object string) bool {
	return iam.evaluateAttachedIAMPolicies(r, identity, action, bucket, object) == attachedIAMPolicyAllow
}

// isActionExplicitlyDeniedByIAM reports whether the identity's attached IAM
// policies (or its groups') explicitly deny action on resource, evaluated by the
// advanced IAM manager — the same engine authorizeWithIAM uses, and where both
// static-config and runtime policies are kept in sync. Unlike VerifyActionPermission
// it does not require an allow, so it enforces AWS deny-always-wins where the allow
// comes from elsewhere (e.g. a role trust policy). Fails closed on evaluation error.
// listing tells that r lists a bucket: HeadBucket needs the same action, for one.
func (iam *IdentityAccessManagement) isActionExplicitlyDeniedByIAM(r *http.Request, identity *Identity, principal, action, resource string, listing bool) bool {
	return iam.explicitDenyByIAM(r, identity, principal, action, resource, listing) != s3err.ErrNone
}

// explicitDenyByIAM is isActionExplicitlyDeniedByIAM for callers that answer the request:
// it tells a refusal from a policy that cannot be loaded.
func (iam *IdentityAccessManagement) explicitDenyByIAM(r *http.Request, identity *Identity, principal, action, resource string, listing bool) s3err.ErrorCode {
	if identity == nil || iam.iamIntegration == nil {
		return s3err.ErrNone
	}
	provider, ok := iam.iamIntegration.(IAMManagerProvider)
	if !ok {
		return s3err.ErrNone
	}

	policyNames := make([]string, len(identity.PolicyNames))
	copy(policyNames, identity.PolicyNames)
	iam.m.RLock()
	for _, gn := range iam.groupNamesLocked(identity) {
		if g, exists := iam.groups[gn]; exists && !g.Disabled {
			policyNames = append(policyNames, g.PolicyNames...)
		}
	}
	iam.m.RUnlock()

	// A chained caller authenticates with an STS session token whose inline
	// session policy can also carry an explicit deny.
	sessionToken := extractSessionToken(r)

	if len(policyNames) == 0 && sessionToken == "" {
		return s3err.ErrNone
	}

	manager := provider.GetIAMManager()
	if manager == nil {
		return s3err.ErrNone
	}
	var requestContext map[string]interface{}
	if s3iam, ok := iam.iamIntegration.(*S3IAMIntegration); ok {
		requestContext = s3iam.extractRequestContext(r)
	}
	if requestContext == nil {
		requestContext = make(map[string]interface{})
	}
	policy_engine.AddIdentityClaims(requestContext, identity.Claims)
	for key, values := range conditionalWriteKeys(r, action) {
		requestContext[key] = values
	}
	if listing {
		for key, value := range bucketListingConditions(r, "") {
			requestContext[key] = value
		}
	}
	denied, err := manager.IsPrincipalActionExplicitlyDenied(r.Context(), principal, action, resource, policyNames, sessionToken, requestContext, policy_engine.OriginalGrantConditionsFromRequest(r))
	if err != nil {
		glog.Warningf("explicit-deny check failed for %s, denying: %v", identity.Name, err)
		return iamErrorCode(err)
	}
	if denied {
		return s3err.ErrAccessDenied
	}
	return s3err.ErrNone
}

// isActionExplicitlyDeniedByApplicablePolicies reports whether any applicable
// identity-side policy (attached IAM policies, enabled-group policies, or the
// IAM-integration session policy) explicitly denies the action. A bucket
// policy may supply the Allow an identity policy omits, but it must not
// override a matching explicit Deny. A nil identity has no identity-side
// policy plane, so the bucket policy remains authoritative for public access.
func (iam *IdentityAccessManagement) isActionExplicitlyDeniedByApplicablePolicies(r *http.Request, identity *Identity, action Action, bucket, object string) bool {
	return iam.explicitDenyByApplicablePolicies(r, identity, action, bucket, object) != s3err.ErrNone
}

func (iam *IdentityAccessManagement) explicitDenyByApplicablePolicies(r *http.Request, identity *Identity, action Action, bucket, object string) s3err.ErrorCode {
	if identity == nil {
		return s3err.ErrNone
	}
	if errCode := iam.explicitDenyForVendedTo(r, identity, action, bucket, object); errCode != s3err.ErrNone {
		return errCode
	}
	if iam.evaluateAttachedIAMPolicies(r, identity, action, bucket, object) == attachedIAMPolicyDeny {
		return s3err.ErrAccessDenied
	}
	s3Action, resourceArn := resolveS3AuthTarget(action, bucket, object, r)
	principal := buildPrincipalARN(identity, r)
	return iam.explicitDenyByIAM(r, identity, principal, s3Action, resourceArn, isBucketListingRequest(r, action))
}

// explicitDenyForVendedTo answers whether the user that a table catalog handed
// this session out to has a policy that denies the action. What the user only
// has no Allow for, it gets from the catalog. Bucket policies are left to the
// session's own principal: they often keep all but the catalog's role away.
func (iam *IdentityAccessManagement) explicitDenyForVendedTo(r *http.Request, identity *Identity, action Action, bucket, object string) s3err.ErrorCode {
	if identity.vendedTo == nil {
		return s3err.ErrNone
	}
	// The token of the request is that of the session, not one of the user.
	r = r.Clone(s3_constants.IgnoreSessionTokenInContext(r.Context()))
	scrubInternalHeaders(r)
	return iam.explicitDenyByApplicablePolicies(r, identity.vendedTo, action, bucket, object)
}

// authorizationRoute is the mechanism that decides a request/identity pair's
// permissions: the IAM integration, locally attached IAM policies, the
// identity's legacy Actions, or nothing at all.
type authorizationRoute int

const (
	authorizeViaIAMIntegration authorizationRoute = iota
	authorizeViaAttachedPolicies
	authorizeViaLegacyActions
	authorizeDenied
)

// groupNamesLocked returns the groups that the identity is a member of. The caller holds
// iam.m. A group can still list the anonymous identity after its removal, and that is not
// for everyone.
func (iam *IdentityAccessManagement) groupNamesLocked(identity *Identity) []string {
	if identity == everyone {
		return nil
	}
	return iam.userGroups[identity.Name]
}

// attachedPolicyNames returns the identity's own policy names plus the ones it
// inherits from its enabled groups. The copy keeps callers from mutating the
// shared identity.
func (iam *IdentityAccessManagement) attachedPolicyNames(identity *Identity) []string {
	iam.m.RLock()
	defer iam.m.RUnlock()

	return iam.attachedPolicyNamesLocked(identity)
}

func (iam *IdentityAccessManagement) attachedPolicyNamesLocked(identity *Identity) []string {
	names := slices.Clone(identity.PolicyNames)
	for _, groupName := range iam.groupNamesLocked(identity) {
		if g, exists := iam.groups[groupName]; exists && !g.Disabled {
			names = append(names, g.PolicyNames...)
		}
	}
	return names
}

// presignedSessionTokenKey has the token of a presigned URL in the context of a request
// that objectKeyPolicyRequest made from it.
type presignedSessionTokenKey struct{}

// extractSessionToken returns the request's session token, whichever transport
// carried it: the internal header set after JWT authentication, the
// X-Amz-Security-Token header, or the presigned-URL query parameter.
func extractSessionToken(r *http.Request) string {
	if s3_constants.IsSessionTokenIgnored(r.Context()) {
		return ""
	}
	if token := r.Header.Get(s3_constants.SeaweedFSSessionTokenHeader); token != "" {
		return token
	}
	if token := r.Header.Get("X-Amz-Security-Token"); token != "" {
		return token
	}
	if token, ok := r.Context().Value(presignedSessionTokenKey{}).(string); ok {
		return token
	}
	return r.URL.Query().Get("X-Amz-Security-Token")
}

// hasSessionToken reports whether the request carries an STS session token,
// whose session policies are known only to the IAM integration.
func hasSessionToken(r *http.Request) bool {
	return extractSessionToken(r) != ""
}

// authorizationRoute picks the mechanism, so every caller routes identically.
// Traditional identities (with Actions from -s3.config) use legacy auth,
// JWT/STS identities (no Actions or having a session token) use IAM
// authorization. A request with a session token must go through the IAM
// integration so session policies are enforced.
func (iam *IdentityAccessManagement) authorizationRoute(r *http.Request, identity *Identity) authorizationRoute {
	sessionToken := hasSessionToken(r)
	iam.m.RLock()
	groupsHavePolicies := false
	for _, gn := range iam.groupNamesLocked(identity) {
		if g, ok := iam.groups[gn]; ok && !g.Disabled && len(g.PolicyNames) > 0 {
			groupsHavePolicies = true
			break
		}
	}
	iam.m.RUnlock()
	hasAttachedPolicies := len(identity.PolicyNames) > 0 || groupsHavePolicies

	if (len(identity.Actions) == 0 || sessionToken || hasAttachedPolicies) && iam.iamIntegration != nil {
		return authorizeViaIAMIntegration
	}
	if hasAttachedPolicies {
		return authorizeViaAttachedPolicies
	}
	if len(identity.Actions) > 0 {
		return authorizeViaLegacyActions
	}
	return authorizeDenied
}

// VerifyActionPermission checks if the identity is allowed to perform the action on the resource.
// It handles both traditional identities (via Actions) and IAM/STS identities (via Policy).
func (iam *IdentityAccessManagement) VerifyActionPermission(r *http.Request, identity *Identity, action Action, bucket, object string) s3err.ErrorCode {
	// Fail closed if identity is nil
	if identity == nil {
		glog.V(3).Infof("VerifyActionPermission called with nil identity for action %s on %s/%s", action, bucket, object)
		return s3err.ErrAccessDenied
	}
	if !identity.allowsPermissionBoundary(r, action, bucket, object) {
		return s3err.ErrAccessDenied
	}
	if errCode := iam.explicitDenyForVendedTo(r, identity, action, bucket, object); errCode != s3err.ErrNone {
		return errCode
	}

	switch iam.authorizationRoute(r, identity) {
	case authorizeViaIAMIntegration:
		return iam.authorizeWithIAM(r, identity, action, bucket, object)
	case authorizeViaAttachedPolicies:
		// Attached IAM policies are authoritative for IAM users. The legacy Actions
		// field is a lossy projection that cannot represent deny statements,
		// conditions, or fine-grained action differences such as PutObject vs
		// DeleteObject.
		switch iam.evaluateAttachedIAMPolicies(r, identity, action, bucket, object) {
		case attachedIAMPolicyAllow:
			return s3err.ErrNone
		case attachedIAMPolicyDeny:
			return s3err.ErrAccessDenied
		default:
			// No matching statement: a native bare Admin grant survives
			// attaching a policy (issue #11226). Scoped actions are not
			// consulted because inline policies flatten lossily into Actions.
			if slices.Contains(identity.Actions, s3_constants.ACTION_ADMIN) {
				return s3err.ErrNone
			}
			return s3err.ErrAccessDenied
		}
	case authorizeViaLegacyActions:
		grants := &Identity{Name: identity.Name, Actions: identity.Actions}
		canDo := func(bucket string) bool { return grants.CanDo(action, bucket, object) }
		if !policy_engine.MatchesResourceARN(bucket, canDo) {
			// The multipart listing routes are gated on ACTION_READ, but a
			// grant may name the listing operation itself.
			listing := multipartListingAction(r, action)
			if listing == "" || !grants.CanDo(listing, bucket, object) {
				return s3err.ErrAccessDenied
			}
		}
		return s3err.ErrNone
	default:
		return s3err.ErrAccessDenied
	}
}

// canListBucketsFromOwnerIndex reports whether ListBuckets for this identity
// can be served from the bucket owner index instead of scanning /buckets, and
// if so which bucket names its permissions may grant beyond ownership.
//
// Only an identity whose grants name every bucket they can reach can be served
// from the index. Admins, a bare "List" grant, a wildcard action pattern and a
// wildcard policy resource all match buckets the identity does not name, so
// their visible set only comes out of the full scan.
func (iam *IdentityAccessManagement) canListBucketsFromOwnerIndex(r *http.Request, identity *Identity) (ok bool, granted []string) {
	// Fail closed on a nil identity: the scan path filters every bucket out
	// without dereferencing it, while the index path would need its name.
	if identity == nil || identity.isAdmin() || len(identity.permissionBoundary) > 0 {
		return false, nil
	}

	if iam.authorizationRoute(r, identity) != authorizeViaLegacyActions {
		return iam.bucketsNamedByAttachedPolicies(r, identity)
	}

	for _, a := range identity.Actions {
		act := string(a)
		if act == string(s3_constants.ACTION_LIST) {
			return false, nil
		}
		if strings.ContainsAny(act, "*?") {
			return false, nil
		}
		if colon := strings.Index(act, ":"); colon >= 0 {
			bucket := act[colon+1:]
			if slash := strings.Index(bucket, "/"); slash >= 0 {
				bucket = bucket[:slash]
			}
			if bucket != "" {
				granted = append(granted, bucket)
			}
		}
	}
	return true, granted
}

// bucketsNamedByAttachedPolicies collects the buckets the identity's own and
// group policies name in a statement allowing s3:ListBucket, the permission
// bucketVisibleToIdentity checks. The names are candidates that the caller
// re-checks against the full policy evaluation. Enumeration fails on a policy
// this gateway does not hold, such as an STS session policy.
func (iam *IdentityAccessManagement) bucketsNamedByAttachedPolicies(r *http.Request, identity *Identity) (ok bool, granted []string) {
	if hasSessionToken(r) {
		return false, nil
	}

	policyNames := iam.attachedPolicyNames(identity)
	// Nothing attached: the identity reaches only what it owns.
	if len(policyNames) == 0 {
		return true, nil
	}

	iam.m.RLock()
	engine := iam.iamPolicyEngine
	iam.m.RUnlock()
	if engine == nil {
		return false, nil
	}

	for _, policyName := range policyNames {
		names, complete := engine.BucketsAllowedForAction(policyName, s3_constants.S3_ACTION_LIST_BUCKET)
		if !complete {
			return false, nil
		}
		granted = append(granted, names...)
	}
	return true, granted
}

// authorizeObjectKeyAction authorizes action on bucket/objectKey for an
// already-authenticated identity, for a key the request URL does not name: a
// copy/rename source, a DeleteObjects body key, or a POST Object form key. It
// evaluates the bucket policy (an explicit Deny wins) and then IAM/identity
// against a synthetic <method> /<bucket>/<objectKey> request, so ResolveS3Action
// and buildResourceARN target the object rather than whatever the real URL and
// its query describe. versionId, when set, and the STS session token ride along
// for policy conditions. The callers check whether auth is enabled.
// authQueryParams are the query keys carrying a request's authentication
// material (SigV2 and SigV4 presign parameters). None steer ResolveS3Action,
// so they can ride along on a synthesized request.
var authQueryParams = []string{
	"AWSAccessKeyId", "Signature", "Expires",
	"X-Amz-Algorithm", "X-Amz-Credential", "X-Amz-Date", "X-Amz-Expires",
	"X-Amz-Signature", "X-Amz-SignedHeaders",
}

// maxPolicyAuthValueLen is more than the time of a signature takes, which a policy reads.
// Of the other authQueryParams, it only matters that they are there.
const maxPolicyAuthValueLen = 256

// objectKeyPolicyRequest synthesizes a <method> /<bucket>/<objectKey> request
// for policy evaluation against a key the real URL does not name. The query is
// built from scratch so a param on the real request (delete, uploadId,
// partNumber, ...) cannot steer ResolveS3Action off the intended action; the
// versionId and the auth-material params ride along so auth-derived policy
// conditions (s3:authType) evaluate as they did on the real request. What checks many
// keys makes one without a key first, so that the query of the client is read once.
func objectKeyPolicyRequest(r *http.Request, method, bucket, objectKey, versionId string) *http.Request {
	keyReq := mux.SetURLVars(r.WithContext(policy_engine.WithRequestVersionId(r.Context(), versionId)), map[string]string{"bucket": bucket, "object": objectKey})
	keyURL := &url.URL{
		Scheme: r.URL.Scheme,
		Host:   r.URL.Host,
		Path:   "/" + bucket + "/" + objectKey,
	}
	keyQuery := make(url.Values)
	if versionId != "" {
		keyQuery.Set("versionId", versionId)
	}
	query := r.URL.Query()
	for _, key := range authQueryParams {
		// Only the first value is read, and repeats count against the limit of url.ParseQuery.
		if query.Has(key) {
			value := query.Get(key)
			keyQuery.Set(key, value[:min(len(value), maxPolicyAuthValueLen)])
		}
	}
	// Not in the query, where a long token is unescaped again for each key, and not a
	// header, which a policy could tell from those of the client.
	if token := query.Get("X-Amz-Security-Token"); token != "" {
		keyReq = keyReq.WithContext(context.WithValue(keyReq.Context(), presignedSessionTokenKey{}, token))
	}
	if len(keyQuery) > 0 {
		keyURL.RawQuery = keyQuery.Encode()
	}
	keyReq.URL = keyURL
	keyReq.Method = method
	keyReq.RequestURI = ""
	keyReq.Body = nil
	keyReq.GetBody = nil
	keyReq.ContentLength = 0
	return keyReq
}

// evaluateBucketPolicy evaluates the bucket policy before the handler reads
// the object. Read that early, a negated condition on s3:ExistingObjectTag
// sees no tag and would deny an object whose tag satisfies it, and an Allow
// with such a condition does not count yet. If that can change the answer, the
// policy is decided again on the tags the object has, which the caller puts in
// the request's context if it has read them. The returned request
// carries those tags to the identity checks, which evaluate the mirrored
// bucket policy again.
func (iam *IdentityAccessManagement) evaluateBucketPolicy(bucket, object, action, principal string, r *http.Request, claims map[string]interface{}) (policyReq *http.Request, allowed, evaluated bool, err error) {
	allowed, evaluated, err = iam.policyEngine.EvaluatePolicy(bucket, object, action, principal, r, claims, nil)
	effect := policy_engine.PolicyEffectAllow
	if evaluated {
		effect = policy_engine.PolicyEffectDeny
	}
	if err != nil || allowed || object == "" || object == "/" ||
		iam.objectEntryForPolicy == nil || !iam.policyEngine.HasExistingObjectTagCondition(bucket, effect) {
		return r, allowed, evaluated, err
	}
	extended, known := policy_engine.ExistingObjectTags(r.Context())
	if !known {
		extended, known = iam.objectEntryForPolicy(r, bucket, object)
	}
	if !known {
		return r, false, evaluated, nil
	}
	extended = readObjectEntry(extended)
	r = r.WithContext(policy_engine.WithExistingObjectTags(r.Context(), extended))
	allowed, evaluated, err = iam.policyEngine.EvaluatePolicy(bucket, object, action, principal, r, claims, extended)
	return r, allowed, evaluated, err
}

// loadBucketPolicy brings the policy of a bucket into the policy engine. A bucket that does
// not exist has none. Any other failure has to end the request: to the engine, a policy
// that is not loaded is no policy.
func (iam *IdentityAccessManagement) loadBucketPolicy(bucket string) s3err.ErrorCode {
	if iam.primeBucketForIAM == nil {
		return s3err.ErrNone
	}
	if errCode := iam.primeBucketForIAM(bucket); errCode != s3err.ErrNoSuchBucket {
		return errCode
	}
	return s3err.ErrNone
}

func (iam *IdentityAccessManagement) authorizeObjectKeyAction(r *http.Request, identity *Identity, method string, action Action, bucket, objectKey, versionId string) s3err.ErrorCode {
	if identity == nil {
		return s3err.ErrAccessDenied
	}
	if !identity.allowsPermissionBoundary(r, action, bucket, objectKey) {
		return s3err.ErrAccessDenied
	}

	keyReq := objectKeyPolicyRequest(r, method, bucket, objectKey, versionId)

	if iam.policyEngine != nil {
		if errCode := iam.loadBucketPolicy(bucket); errCode != s3err.ErrNone {
			return errCode
		}
		principal := buildPrincipalARN(identity, keyReq)
		policyReq, allowed, evaluated, err := iam.evaluateBucketPolicy(bucket, objectKey, string(action), principal, keyReq, identity.Claims)
		keyReq = policyReq
		if err != nil {
			glog.Errorf("policy evaluation failed for %s %s/%s: %v - denying", action, bucket, objectKey, err)
			return s3err.ErrAccessDenied
		}
		if evaluated && !allowed {
			return s3err.ErrAccessDenied
		}
		policyAllows := evaluated
		return iam.decideOnObjectTags(keyReq, bucket, objectKey, func(r *http.Request) s3err.ErrorCode {
			return iam.decideIdentity(r, identity, action, bucket, objectKey, policyAllows)
		})
	}

	return iam.decideOnObjectTags(keyReq, bucket, objectKey, func(r *http.Request) s3err.ErrorCode {
		return iam.VerifyActionPermission(r, identity, action, bucket, objectKey)
	})
}

// decideIdentity applies the caller's own policies after the bucket policy:
// with an Allow there, an explicit identity or group Deny refuses, and so does
// a session policy that does not allow the action; without one, the identity
// must allow.
func (iam *IdentityAccessManagement) decideIdentity(r *http.Request, identity *Identity, action Action, bucket, object string, bucketPolicyAllows bool) s3err.ErrorCode {
	if !bucketPolicyAllows {
		return iam.VerifyActionPermission(r, identity, action, bucket, object)
	}
	errCode := iam.explicitDenyByApplicablePolicies(r, identity, action, bucket, object)
	if errCode == s3err.ErrAccessDenied {
		glog.V(3).Infof("identity policy explicitly denies %s to %s on %s/%s despite bucket policy allow", identity.Name, action, bucket, object)
	}
	return errCode
}

// decideOnObjectTags returns what decide answers for the request. If a
// statement that applies to it has a condition on s3:ExistingObjectTag and
// the object's tags were not read yet, they are read and decide answers again.
func (iam *IdentityAccessManagement) decideOnObjectTags(r *http.Request, bucket, object string, decide func(*http.Request) s3err.ErrorCode) s3err.ErrorCode {
	if _, read := policy_engine.ExistingObjectTags(r.Context()); read || object == "" || object == "/" || iam.objectEntryForPolicy == nil {
		return decide(r)
	}
	ctx, used := policy_engine.WithObjectTagUse(r.Context())
	errCode := decide(r.WithContext(ctx))
	if !used() {
		return errCode
	}
	extended, found := iam.objectEntryForPolicy(r, bucket, object)
	if !found {
		return errCode
	}
	return decide(r.WithContext(policy_engine.WithExistingObjectTags(ctx, readObjectEntry(extended))))
}

// AuthorizeCopySource verifies the caller is allowed to read the CopyObject /
// UploadPartCopy source. The Auth middleware only checks the destination
// (s3:PutObject) because routing keys on the request URL; without this call,
// an STS session token scoped to a prefix could copy from any other prefix in
// the same bucket. Returns s3err.ErrNone when allowed or when auth is disabled.
func (iam *IdentityAccessManagement) AuthorizeCopySource(r *http.Request, identity *Identity, srcBucket, srcObject, srcVersionId string) s3err.ErrorCode {
	if !iam.isEnabled() {
		return s3err.ErrNone
	}
	if srcBucket == "" {
		return s3err.ErrNone
	}
	return iam.authorizeObjectKeyAction(r, identity, http.MethodGet, s3_constants.ACTION_READ, srcBucket, srcObject, srcVersionId)
}

// deniesObjectRead reports whether a policy denies the caller to read an object
// with these attributes, no matter who allows it, or whether that is unknown.
func (iam *IdentityAccessManagement) deniesObjectRead(r *http.Request, bucket, object string, extended map[string][]byte) bool {
	const action = s3_constants.ACTION_READ
	identity, _ := s3_constants.GetIdentityFromContext(r).(*Identity)
	if identity == nil || !identity.allowsPermissionBoundary(r, action, bucket, object) {
		return true
	}
	extended = readObjectEntry(extended)
	r = objectKeyPolicyRequest(r, http.MethodGet, bucket, object, "")
	r = r.WithContext(policy_engine.WithExistingObjectTags(r.Context(), extended))
	if iam.policyEngine != nil {
		if iam.loadBucketPolicy(bucket) != s3err.ErrNone {
			return true
		}
		allowed, evaluated, err := iam.policyEngine.EvaluatePolicy(bucket, object, action, buildPrincipalARN(identity, r), r, identity.Claims, extended)
		if err != nil || evaluated && !allowed {
			return true
		}
	}
	return iam.decideIdentity(r, identity, action, bucket, object, true) != s3err.ErrNone
}

// AuthorizeObjectDelete authorizes removing one key the request URL does not
// name: a key from a DeleteObjects body, or the source of a RenameObject.
func (iam *IdentityAccessManagement) AuthorizeObjectDelete(r *http.Request, identity *Identity, bucket, objectKey, versionId string) s3err.ErrorCode {
	if !iam.isEnabled() {
		return s3err.ErrNone
	}
	if bucket == "" || objectKey == "" {
		return s3err.ErrNone
	}
	return iam.authorizeObjectKeyAction(r, identity, http.MethodDelete, s3_constants.ACTION_WRITE, bucket, objectKey, versionId)
}

// AuthorizeObjectWrite authorizes writing one key the request URL does not name:
// a POST Object (presigned-POST / HTML-form) upload carries its key in the
// multipart form, so the Auth middleware only checked the coarse bucket-level
// Write action. This runs the same per-object authorization the PUT path applies.
func (iam *IdentityAccessManagement) AuthorizeObjectWrite(r *http.Request, identity *Identity, bucket, objectKey string) s3err.ErrorCode {
	if !iam.isEnabled() {
		return s3err.ErrNone
	}
	if bucket == "" || objectKey == "" {
		return s3err.ErrAccessDenied
	}
	errCode := iam.authorizeObjectKeyAction(r, identity, http.MethodPut, s3_constants.ACTION_WRITE, bucket, objectKey, "")
	if errCode == s3err.ErrNone && len(policy_engine.RequestObjectTags(r)) > 0 {
		errCode = iam.authorizeUploadTags(r, identity, bucket, objectKey)
	}
	return errCode
}

// authorizeUploadTags decides whether an upload that is allowed may also set its tags.
// That takes s3:PutObjectTagging, as in AWS: policies can grant access by tags. The Write
// action has always covered the tags of an upload, so for a caller with that one only a
// policy that denies it counts.
func (iam *IdentityAccessManagement) authorizeUploadTags(r *http.Request, identity *Identity, bucket, object string) s3err.ErrorCode {
	const action = s3_constants.ACTION_TAGGING
	// Without the query, the request is not one to start a multipart upload, and names its
	// tags in the context.
	tags := policy_engine.RequestObjectTags(r)
	r = objectKeyPolicyRequest(r, r.Method, bucket, object, "")
	r = r.WithContext(policy_engine.WithRequestObjectTags(r.Context(), tags))
	if len(identity.permissionBoundary) > 0 {
		// The actions a service account is limited to include Write, or the upload would
		// not be allowed. That covers its tags, too.
		unbounded := *identity
		unbounded.permissionBoundary = nil
		identity = &unbounded
	}
	policyAllows := false
	if iam.policyEngine != nil {
		if errCode := iam.loadBucketPolicy(bucket); errCode != s3err.ErrNone {
			return errCode
		}
		policyReq, allowed, evaluated, err := iam.evaluateBucketPolicy(bucket, object, action, buildPrincipalARN(identity, r), r, identity.Claims)
		if err != nil || evaluated && !allowed {
			return s3err.ErrAccessDenied
		}
		r, policyAllows = policyReq, allowed
	}
	return iam.decideOnObjectTags(r, bucket, object, func(r *http.Request) s3err.ErrorCode {
		errCode := iam.decideIdentity(r, identity, action, bucket, object, policyAllows)
		if errCode != s3err.ErrNone && iam.authorizationRoute(r, identity) == authorizeViaLegacyActions {
			return iam.VerifyActionPermission(r, identity, s3_constants.ACTION_WRITE, bucket, object)
		}
		return errCode
	})
}

// AuthorizeObjectAclWrite authorizes setting an ACL on one key the request URL
// does not name: a POST Object upload promotes its acl form field and any
// x-amz-grant-* fields onto the upload's ACL headers, which the PUT path only
// applies after an s3:PutObjectAcl grant.
func (iam *IdentityAccessManagement) AuthorizeObjectAclWrite(r *http.Request, identity *Identity, bucket, objectKey string) s3err.ErrorCode {
	if !iam.isEnabled() {
		return s3err.ErrNone
	}
	if bucket == "" || objectKey == "" {
		return s3err.ErrAccessDenied
	}
	return iam.authorizeObjectKeyAction(r, identity, http.MethodPut, s3_constants.ACTION_WRITE_ACP, bucket, objectKey, "")
}

// authorizeWithIAM authorizes requests using the IAM integration policy engine
func (iam *IdentityAccessManagement) authorizeWithIAM(r *http.Request, identity *Identity, action Action, bucket string, object string) s3err.ErrorCode {
	if !identity.allowsPermissionBoundary(r, action, bucket, object) {
		return s3err.ErrAccessDenied
	}
	ctx := r.Context()

	// The evaluation below consults the bucket-policy:<bucket> mirror, so the
	// bucket's lazy load (which backfills that mirror) must happen first -
	// nothing earlier on a denied request's path would ever trigger it.
	if bucket != "" && !strings.HasPrefix(string(action), "s3vectors:") && !strings.HasPrefix(string(action), "iam:") && !strings.HasPrefix(string(action), "sts:") {
		if errCode := iam.loadBucketPolicy(bucket); errCode != s3err.ErrNone {
			return errCode
		}
	}

	// JWT authentication records its token in SeaweedFSSessionTokenHeader;
	// SigV4 requests carry it as X-Amz-Security-Token.
	sessionToken := extractSessionToken(r)
	principal := r.Header.Get(s3_constants.SeaweedFSPrincipalHeader)

	policyNames := iam.attachedPolicyNames(identity)

	iamIdentity := &IAMIdentity{
		Name:        identity.Name,
		Account:     identity.Account,
		PolicyNames: policyNames,
		Claims:      identity.Claims, // Copy claims for policy variable substitution
	}

	// A native bare Admin grant survives attaching a policy (issue #11226);
	// an explicit Deny in an attached policy still wins. This runs before the
	// auth-path switch so an Admin identity without a session principal or
	// PrincipalArn is still authorized through its native grant.
	if slices.Contains(identity.Actions, s3_constants.ACTION_ADMIN) {
		s3Action, resourceArn := resolveS3AuthTarget(action, bucket, object, r)
		principal := buildPrincipalARN(identity, r)
		return iam.explicitDenyByIAM(r, identity, principal, s3Action, resourceArn, isBucketListingRequest(r, action))
	}

	// Determine authorization path and configure identity
	authPath := determineIAMAuthPath(sessionToken, principal, identity.PrincipalArn)
	switch authPath {
	case iamAuthPathJWT:
		// JWT-based authentication - use session token and principal from headers
		iamIdentity.Principal = principal
		iamIdentity.SessionToken = sessionToken
		glog.V(3).Infof("Using JWT-based IAM authorization for principal: %s", principal)
	case iamAuthPathSTS_V4:
		// STS V4 signature authentication - use session token (from X-Amz-Security-Token) with principal ARN
		iamIdentity.Principal = identity.PrincipalArn
		iamIdentity.SessionToken = sessionToken
		glog.V(3).Infof("Using STS V4 signature IAM authorization for principal: %s with session token", identity.PrincipalArn)
	case iamAuthPathStatic_V4:
		// Static V4 signature authentication - use principal ARN without session token
		iamIdentity.Principal = identity.PrincipalArn
		iamIdentity.SessionToken = ""
		glog.V(3).Infof("Using static V4 signature IAM authorization for principal: %s", identity.PrincipalArn)
	default:
		glog.V(3).Info("No valid principal information for IAM authorization")
		return s3err.ErrAccessDenied
	}

	// Use IAM integration for authorization
	return iam.iamIntegration.AuthorizeAction(ctx, iamIdentity, action, bucket, object, r)
}

// resolveS3AuthTarget mirrors the action and resource resolution that
// AuthorizeAction applies, so the native-permission floor's explicit-deny
// check evaluates the same action and resource ARN as the policy engine.
func resolveS3AuthTarget(action Action, bucket, object string, r *http.Request) (s3Action, resourceArn string) {
	if strings.HasPrefix(string(action), "s3vectors:") || strings.HasPrefix(string(action), "s3tables:") {
		return string(action), bucket
	}
	resourceObjectKey := object
	if isBucketListingRequest(r, action) {
		resourceObjectKey = ""
	}
	resourceArn = buildS3ResourceArn(bucket, resourceObjectKey)
	s3Action = ResolveS3Action(r, string(action), bucket, resourceObjectKey)
	return
}

// isStaticPolicy reports whether a config file of this server has the policy.
func (iam *IdentityAccessManagement) isStaticPolicy(name string) bool {
	iam.m.RLock()
	defer iam.m.RUnlock()
	return iam.staticPolicies[name] != nil
}

// setStaticPoliciesLocked combines the policies of the -config file with those of
// the -iam.config file. The former win, unless the proto parser found no document.
// Must be called with iam.m held, and rebuildIAMPolicyEngineLocked after it.
func (iam *IdentityAccessManagement) setStaticPoliciesLocked(filePolicies, iamConfigPolicies map[string]*iam_pb.Policy) {
	iam.filePolicies = filePolicies
	iam.iamConfigPolicies = iamConfigPolicies
	iam.staticPolicies = make(map[string]*iam_pb.Policy, len(filePolicies)+len(iamConfigPolicies))
	maps.Copy(iam.staticPolicies, iamConfigPolicies)
	for name, policy := range filePolicies {
		if policy.Content != "" || iamConfigPolicies[name] == nil {
			iam.staticPolicies[name] = policy
		}
	}
}

// withoutRemovedPolicies returns iamConfigPolicies with an empty document for each
// policy that the file had before and has no longer. Its name stays taken until a
// restart: the policy store may hold the copy that was written at startup.
func withoutRemovedPolicies(iamConfigPolicies, before, now map[string]*iam_pb.Policy) map[string]*iam_pb.Policy {
	remaining := maps.Clone(iamConfigPolicies)
	for name := range before {
		if now[name] == nil && remaining[name] != nil {
			glog.V(0).Infof("IAM policy %q is no longer in the config file, its name can be used again after a restart", name)
			remaining[name] = &iam_pb.Policy{Name: name}
		}
	}
	return remaining
}

func isSameFile(a, b string) bool {
	infoA, errA := os.Stat(a)
	infoB, errB := os.Stat(b)
	return errA == nil && errB == nil && os.SameFile(infoA, infoB)
}

// reportShadowedPoliciesLocked warns once about each stored policy that a config
// file's policy of the same name replaces. Must be called with iam.m held.
func (iam *IdentityAccessManagement) reportShadowedPoliciesLocked(stored []*iam_pb.Policy) {
	for _, policy := range stored {
		if iam.staticPolicies[policy.Name] == nil || iam.shadowedPolicyNames[policy.Name] {
			continue
		}
		if iam.shadowedPolicyNames == nil {
			iam.shadowedPolicyNames = make(map[string]bool)
		}
		iam.shadowedPolicyNames[policy.Name] = true
		glog.Warningf("IAM policy %q is defined in a config file, the stored policy of that name is not used", policy.Name)
	}
}

// PutPolicy adds or updates a policy. One of a config file stays as it is there.
func (iam *IdentityAccessManagement) PutPolicy(name string, content string) error {
	iam.reloadMu.Lock()
	defer iam.reloadMu.Unlock()
	iam.m.Lock()
	if iam.staticPolicies[name] != nil {
		iam.m.Unlock()
		return nil
	}
	iam.m.Unlock()
	deleted := false
	if store := iam.sharedStore(); store != nil {
		stored, err := store.GetPolicy(context.Background(), name)
		if err != nil {
			iam.scheduleReload("policy " + name + " could not be read")
			return err
		}
		if deleted = stored == nil; !deleted {
			document, err := json.Marshal(stored)
			if err != nil {
				return fmt.Errorf("failed to marshal policy %q: %w", name, err)
			}
			content = string(document)
		}
	}
	iam.m.Lock()
	if iam.policies == nil {
		iam.policies = make(map[string]*iam_pb.Policy)
	}
	iam.ensureIAMPolicyEngine()
	// Remove old entry first so that a parse failure doesn't leave a stale allow.
	_ = iam.iamPolicyEngine.DeleteBucketPolicy(name)
	if deleted {
		delete(iam.policies, name)
	} else {
		iam.policies[name] = &iam_pb.Policy{Name: name, Content: content}
		iam.compileIAMPolicyLocked(iam.iamPolicyEngine, name, content)
	}
	iam.recheckAdminActionsLocked()
	iam.m.Unlock()
	// Also sync to the advanced IAM Manager's policy engine so that the
	// authorizeWithIAM path (used when identity has policy_names) sees the update.
	// Done after releasing iam.m so the per-request auth RLock path isn't blocked
	// by the policy recompile.
	iam.resyncIAMManagerPolicies()
	return nil
}

// GetPolicy retrieves a policy by name
func (iam *IdentityAccessManagement) GetPolicy(name string) (*iam_pb.Policy, error) {
	iam.m.RLock()
	defer iam.m.RUnlock()
	if policy, ok := iam.policies[name]; ok {
		return policy, nil
	}
	return nil, fmt.Errorf("policy not found: %s", name)
}

// DeletePolicy removes a policy, unless it is one of a config file.
func (iam *IdentityAccessManagement) DeletePolicy(name string) error {
	iam.reloadMu.Lock()
	defer iam.reloadMu.Unlock()
	iam.m.Lock()
	if iam.staticPolicies[name] != nil {
		iam.m.Unlock()
		return nil
	}
	delete(iam.policies, name)
	if iam.iamPolicyEngine != nil {
		_ = iam.iamPolicyEngine.DeleteBucketPolicy(name)
	}
	iam.recheckAdminActionsLocked()
	iam.m.Unlock()
	// Also sync the removal to the advanced IAM Manager's policy engine.
	iam.resyncIAMManagerPolicies()
	return nil
}

// collectPoliciesLocked returns all policies as a slice for SyncRuntimePolicies.
// Caller must hold iam.m (read or write).
func (iam *IdentityAccessManagement) collectPoliciesLocked() []*iam_pb.Policy {
	policies := make([]*iam_pb.Policy, 0, len(iam.policies))
	for _, p := range iam.policies {
		policies = append(policies, p)
	}
	return policies
}

func (iam *IdentityAccessManagement) PutGroup(group *iam_pb.Group) error {
	if group == nil {
		return fmt.Errorf("put group failed: nil group")
	}
	if group.Name == "" {
		return fmt.Errorf("put group failed: empty group name")
	}
	glog.V(1).Infof("IAM: put group %s", group.Name)

	// Serialize the store reads below with their installation under iam.m:
	// the same reloadMu ordering that identity pushes and full reloads use,
	// so a document read here cannot overwrite a newer committed copy.
	iam.reloadMu.Lock()
	defer iam.reloadMu.Unlock()

	if store := iam.sharedStore(); store != nil {
		stored, err := store.GetGroup(context.Background(), group.Name)
		if errors.Is(err, credential.ErrGroupNotFound) {
			glog.V(1).Infof("IAM: group %s was deleted meanwhile", group.Name)
			iam.m.Lock()
			iam.removeGroupLocked(group.Name)
			iam.m.Unlock()
			iam.revalidateInFlight()
			return nil
		}
		if err != nil {
			iam.scheduleReload("group " + group.Name + " could not be read")
			return err
		}
		group = stored
	}

	// As for identity pushes, the wire proto lacks the group's runtime
	// inline policy names; reattach them with their documents, scoped to
	// this group.
	var inlinePolicies []*iam_pb.Policy
	if iam.credentialManager != nil {
		if store, ok := iam.credentialManager.GetStore().(credential.GroupInlinePolicyStore); ok {
			policyNames, err := store.ListGroupInlinePolicies(context.Background(), group.Name)
			if err != nil {
				return err
			}
			for _, policyName := range policyNames {
				runtimeName := inlineGroupPolicyRuntimeName(group.Name, policyName)
				group.PolicyNames = appendUniquePolicyName(group.PolicyNames, runtimeName)
				doc, err := store.GetGroupInlinePolicy(context.Background(), group.Name, policyName)
				if err != nil {
					return err
				}
				if doc == nil {
					continue
				}
				content, err := json.Marshal(doc)
				if err != nil {
					return fmt.Errorf("failed to marshal inline policy %q for group %q: %w", policyName, group.Name, err)
				}
				inlinePolicies = append(inlinePolicies, &iam_pb.Policy{Name: runtimeName, Content: string(content)})
			}
		}
	}

	iam.m.Lock()

	// Remove old reverse index entries for this group
	if old, ok := iam.groups[group.Name]; ok && !old.Disabled {
		for _, member := range old.Members {
			iam.removeUserGroupLocked(member, group.Name)
		}
	}

	iam.groups[group.Name] = group

	// Add new reverse index entries if group is enabled
	if !group.Disabled {
		for _, member := range group.Members {
			iam.userGroups[member] = append(iam.userGroups[member], group.Name)
		}
	}

	if len(inlinePolicies) > 0 {
		if iam.policies == nil {
			iam.policies = make(map[string]*iam_pb.Policy)
		}
		for _, policy := range inlinePolicies {
			iam.policies[policy.Name] = policy
		}
		iam.rebuildIAMPolicyEngineLocked()
	}
	iam.recheckAdminActionsLocked()
	iam.m.Unlock()

	if len(inlinePolicies) > 0 {
		iam.resyncIAMManagerPolicies()
	}
	iam.revalidateInFlight()
	return nil
}

func (iam *IdentityAccessManagement) RemoveGroup(groupName string) {
	glog.V(1).Infof("IAM: remove group %s", groupName)

	defer iam.revalidateInFlight()
	iam.reloadMu.Lock()
	defer iam.reloadMu.Unlock()
	iam.m.Lock()
	defer iam.m.Unlock()

	iam.removeGroupLocked(groupName)
}

func (iam *IdentityAccessManagement) removeGroupLocked(groupName string) {
	if g, ok := iam.groups[groupName]; ok && !g.Disabled {
		for _, member := range g.Members {
			iam.removeUserGroupLocked(member, groupName)
		}
	}
	delete(iam.groups, groupName)
	iam.recheckAdminActionsLocked()
}

// removeUserGroupLocked removes a group from a user's group list.
// Must be called with iam.m held.
func (iam *IdentityAccessManagement) removeUserGroupLocked(username, groupName string) {
	groups := iam.userGroups[username]
	for i, g := range groups {
		if g == groupName {
			iam.userGroups[username] = append(groups[:i], groups[i+1:]...)
			if len(iam.userGroups[username]) == 0 {
				delete(iam.userGroups, username)
			}
			return
		}
	}
}

// ensureIAMPolicyEngine lazily initializes the shared IAM policy engine.
// Must be called with iam.m held.
func (iam *IdentityAccessManagement) ensureIAMPolicyEngine() {
	if iam.iamPolicyEngine == nil {
		iam.iamPolicyEngine = policy_engine.NewPolicyEngine()
		iam.iamPolicyEngine.SetTrustedProxies(iam.trustedProxies)
	}
}

// SetTrustedProxies configures the allowlist used by the IAM policy engine
// when resolving aws:SourceIp from forwarded headers, and applies it to the
// current cached engine if one exists.
func (iam *IdentityAccessManagement) SetTrustedProxies(tp *policy_engine.TrustedProxies) {
	iam.m.Lock()
	iam.trustedProxies = tp
	if iam.iamPolicyEngine != nil {
		iam.iamPolicyEngine.SetTrustedProxies(tp)
	}
	iam.m.Unlock()
}

// LoadTrustedProxies sets the trusted proxies of [s3.trusted_proxies] in the security config, and
// returns them.
func (iam *IdentityAccessManagement) LoadTrustedProxies(v util.Configuration) *policy_engine.TrustedProxies {
	tp := policy_engine.NewTrustedProxies(util.StringSplit(v.GetString("s3.trusted_proxies.white_list"), ","))
	iam.SetTrustedProxies(tp)
	return tp
}

// rebuildIAMPolicyEngineLocked rebuilds the entire IAM policy engine cache
// from the current policies map, after it put the config files' policies there.
// Must be called with iam.m held.
func (iam *IdentityAccessManagement) rebuildIAMPolicyEngineLocked() {
	if iam.policies == nil {
		iam.policies = make(map[string]*iam_pb.Policy, len(iam.staticPolicies))
	}
	maps.Copy(iam.policies, iam.staticPolicies)
	if len(iam.policies) == 0 {
		iam.iamPolicyEngine = nil
		return
	}
	engine := policy_engine.NewPolicyEngine()
	engine.SetTrustedProxies(iam.trustedProxies)
	for name, p := range iam.policies {
		iam.compileIAMPolicyLocked(engine, name, p.Content)
	}
	iam.iamPolicyEngine = engine
}

// compileIAMPolicyLocked puts a policy into the engine, or one that refuses everything if
// it cannot be used. Left out are an empty policy of a config file, which only keeps its
// name taken, and one that the IAM manager can use, as it has a NotAction: the manager
// decides then. Must be called with iam.m held.
func (iam *IdentityAccessManagement) compileIAMPolicyLocked(engine *policy_engine.PolicyEngine, name, content string) {
	err := engine.SetBucketPolicy(name, content)
	if err == nil || content == "" && iam.staticPolicies[name] != nil {
		return
	}
	if iam.iamIntegration != nil {
		var document policy.PolicyDocument
		if json.Unmarshal([]byte(content), &document) == nil && policy.ValidatePolicyDocument(&document) == nil {
			return
		}
	}
	glog.Warningf("IAM policy %q cannot be used, requests of whom it is attached to are refused: %v", name, err)
	if err := engine.SetBucketPolicy(name, policy.UnusablePolicy); err != nil {
		glog.Errorf("IAM policy %q: %v", name, err)
	}
}

// ListPolicies lists all policies
func (iam *IdentityAccessManagement) ListPolicies() []*iam_pb.Policy {
	iam.m.RLock()
	defer iam.m.RUnlock()
	var policies []*iam_pb.Policy
	for _, p := range iam.policies {
		policies = append(policies, p)
	}
	return policies
}
