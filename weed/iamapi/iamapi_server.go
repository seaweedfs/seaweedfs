package iamapi

// https://docs.aws.amazon.com/cli/latest/reference/iam/list-roles.html

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/grace"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/seaweedfs/seaweedfs/weed/util/request_id"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type IamS3ApiConfig interface {
	GetS3ApiConfiguration(s3cfg *iam_pb.S3ApiConfiguration) (err error)
	PutS3ApiConfiguration(s3cfg *iam_pb.S3ApiConfiguration) (err error)
	GetPolicies(policies *Policies) (err error)
	PutPolicies(policies *Policies) (err error)
}

type IamS3ApiConfigure struct {
	option            *IamServerOption
	masterClient      *wdclient.MasterClient
	credentialManager *credential.CredentialManager
}

type IamServerOption struct {
	Masters                     map[string]pb.ServerAddress
	Filers                      []pb.ServerAddress
	Port                        int
	GrpcDialOption              grpc.DialOption
	IamSelfServiceRequiresGrant bool
}

type IamApiServer struct {
	s3ApiConfig     IamS3ApiConfig
	iam             *s3api.IdentityAccessManagement
	shutdownContext context.Context
	shutdownCancel  context.CancelFunc
	masterClient    *wdclient.MasterClient
	// roleStore is where the S3 servers keep the roles on the filer.
	roleStore integration.RoleStore
}

var s3ApiConfigure IamS3ApiConfig

func NewIamApiServer(router *mux.Router, option *IamServerOption) (iamApiServer *IamApiServer, err error) {
	return NewIamApiServerWithStore(router, option, "")
}

func NewIamApiServerWithStore(router *mux.Router, option *IamServerOption, explicitStore string) (iamApiServer *IamApiServer, err error) {
	if len(option.Filers) == 0 {
		return nil, fmt.Errorf("at least one filer address is required")
	}

	masterClient := wdclient.NewMasterClient(option.GrpcDialOption, "", "iam", "", "", "", *pb.NewServiceDiscoveryFromMap(option.Masters))

	// Create a cancellable context for the master client connection
	// This allows graceful shutdown via Shutdown() method
	shutdownCtx, shutdownCancel := context.WithCancel(context.Background())

	// Start KeepConnectedToMaster for volume location lookups
	// IAM config files are typically small and inline, but if they ever have chunks,
	// ReadEntry→StreamContent needs masterClient for volume lookups
	glog.V(0).Infof("IAM API starting master client connection for volume location lookups")
	go masterClient.KeepConnectedToMaster(shutdownCtx)

	configure := &IamS3ApiConfigure{
		option:       option,
		masterClient: masterClient,
	}

	s3ApiConfigure = configure

	s3Option := s3api.S3ApiServerOption{
		Filers:                      option.Filers,
		GrpcDialOption:              option.GrpcDialOption,
		IamSelfServiceRequiresGrant: option.IamSelfServiceRequiresGrant,
	}

	// Initialize FilerClient for IAM - explicit filers only (no discovery as FilerGroup unspecified)
	filerClient := wdclient.NewFilerClient(option.Filers, option.GrpcDialOption, "", &wdclient.FilerClientOption{
		FilerTokenSource: security.FilerAdminToken,
	})
	iam := s3api.NewIdentityAccessManagementWithStore(&s3Option, filerClient, explicitStore)
	// S3 servers trust what this server stores, and may have identities from a
	// config file that it does not know of: no identity here is not "allow all".
	iam.EnableAuthEnforcement()
	iam.LoadTrustedProxies(util.GetViper())
	grace.OnReload(func() {
		util.LoadConfiguration("security", false)
		iam.LoadTrustedProxies(util.GetViper())
	})
	configure.credentialManager = iam.GetCredentialManager()

	roleStore, err := integration.NewFilerRoleStore(nil, func() string { return string(filerClient.GetCurrentFiler()) })
	if err != nil {
		shutdownCancel()
		return nil, err
	}
	roleStore.SetGrpcDialOption(option.GrpcDialOption)

	iamApiServer = &IamApiServer{
		s3ApiConfig:     s3ApiConfigure,
		iam:             iam,
		shutdownContext: shutdownCtx,
		shutdownCancel:  shutdownCancel,
		masterClient:    masterClient,
		roleStore:       roleStore,
	}

	go iam.FollowIamConfigChanges(shutdownCtx, &s3Option)
	go iamApiServer.updateStoredPolicies(shutdownCtx)

	iamApiServer.registerRouter(router)

	return iamApiServer, nil
}

// LoadStaticAccessKeys keeps the access key ids in the config file of an S3 server from being
// given to a user.
func (iama *IamApiServer) LoadStaticAccessKeys(path string) error {
	return iama.iam.GetCredentialManager().LoadStaticAccessKeys(path)
}

func (iama *IamApiServer) registerRouter(router *mux.Router) {
	// SigV4 recomputes the canonical query from the parsed query, so raw ';'
	// pairs that Go would drop must be recovered before verification.
	router.Use(util_http.EscapeSemicolonsInQuery)
	router.Use(s3api.OneValuePerHeader)
	// API Router
	apiRouter := router.PathPrefix("/").Subrouter()
	apiRouter.Use(request_id.Middleware)
	apiRouter.Methods(http.MethodPost).Path("/").HandlerFunc(iama.iam.AuthIamManagement(iama.DoActions))

	// Health probes
	apiRouter.Methods(http.MethodGet, http.MethodHead).Path("/healthz").HandlerFunc(iama.healthzHandler)
	apiRouter.Methods(http.MethodGet, http.MethodHead).Path("/readyz").HandlerFunc(iama.readyzHandler)

	// NotFound
	apiRouter.NotFoundHandler = http.HandlerFunc(s3err.NotFoundHandler)
}

func (iama *IamApiServer) healthzHandler(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
}

func (iama *IamApiServer) readyzHandler(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
}

// Shutdown gracefully stops the IAM API server and releases resources.
// It cancels the master client connection goroutine and closes gRPC connections.
// This method is safe to call multiple times.
//
// Note: This method is called via defer in weed/command/iam.go for best-effort cleanup.
// For proper graceful shutdown on SIGTERM/SIGINT, signal handling should be added to
// the command layer to call this method before process exit.
func (iama *IamApiServer) Shutdown() {
	if iama.shutdownCancel != nil {
		glog.V(0).Infof("IAM API server shutting down, stopping master client connection")
		iama.shutdownCancel()
	}
	if iama.iam != nil {
		iama.iam.Shutdown()
	}
}

func (iama *IamS3ApiConfigure) GetS3ApiConfiguration(s3cfg *iam_pb.S3ApiConfiguration) (err error) {
	return iama.GetS3ApiConfigurationFromCredentialManager(s3cfg)
}

func (iama *IamS3ApiConfigure) PutS3ApiConfiguration(s3cfg *iam_pb.S3ApiConfiguration) (err error) {
	return iama.PutS3ApiConfigurationToCredentialManager(s3cfg)
}

func (iama *IamS3ApiConfigure) GetS3ApiConfigurationFromCredentialManager(s3cfg *iam_pb.S3ApiConfiguration) (err error) {
	config, err := iama.credentialManager.LoadConfiguration(context.Background())
	if err != nil {
		return fmt.Errorf("failed to load configuration from credential manager: %w", err)
	}
	// Use proto.Merge to avoid copying the sync.Mutex embedded in the message
	proto.Merge(s3cfg, config)
	return nil
}

func (iama *IamS3ApiConfigure) PutS3ApiConfigurationToCredentialManager(s3cfg *iam_pb.S3ApiConfiguration) (err error) {
	return iama.credentialManager.SaveConfiguration(context.Background(), s3cfg)
}

func (iama *IamS3ApiConfigure) GetS3ApiConfigurationFromFiler(s3cfg *iam_pb.S3ApiConfiguration) (err error) {
	var buf bytes.Buffer
	err = pb.WithOneOfGrpcFilerClients(false, iama.option.Filers, iama.option.GrpcDialOption, security.FilerAdminToken, func(client filer_pb.SeaweedFilerClient) error {
		if err = filer.ReadEntry(iama.masterClient, client, filer.IamConfigDirectory, filer.IamIdentityFile, &buf); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return err
	}
	if buf.Len() > 0 {
		if err = filer.ParseS3ConfigurationFromBytes(buf.Bytes(), s3cfg); err != nil {
			return err
		}
	}
	return nil
}

func (iama *IamS3ApiConfigure) PutS3ApiConfigurationToFiler(s3cfg *iam_pb.S3ApiConfiguration) (err error) {
	buf := bytes.Buffer{}
	if err := filer.ProtoToText(&buf, s3cfg); err != nil {
		return fmt.Errorf("ProtoToText: %s", err)
	}
	return pb.WithOneOfGrpcFilerClients(false, iama.option.Filers, iama.option.GrpcDialOption, security.FilerAdminToken, func(client filer_pb.SeaweedFilerClient) error {
		err = util.Retry("saveIamIdentity", func() error {
			return filer.SaveInsideFiler(context.Background(), client, filer.IamConfigDirectory, filer.IamIdentityFile, buf.Bytes())
		})
		if err != nil {
			return err
		}
		return nil
	})
}

// GetPolicies returns the merged view of managed, user-inline, and group-inline
// policies from the configured credential store, plus a one-shot fallback read
// of the legacy /etc/iam/policies.json bundle. Routing reads through the
// credential manager keeps the IAM API in sync with the Admin UI; the legacy
// file fallback has the policies that moveLegacyPolicies has not moved into the
// store, or that the store cannot keep.
func (iama *IamS3ApiConfigure) GetPolicies(policies *Policies) (err error) {
	if policies.Policies == nil {
		policies.Policies = make(map[string]policy_engine.PolicyDocument)
	}

	if iama.credentialManager != nil {
		stored, err := iama.loadStoredPolicies(context.Background())
		if err != nil {
			return err
		}
		for name, doc := range stored.Policies {
			policies.Policies[name] = doc
		}
		mergeInline(&policies.InlinePolicies, stored.InlinePolicies)
		mergeInline(&policies.GroupInlinePolicies, stored.GroupInlinePolicies)
		policies.stored = stored

		// filer_etc has read the legacy file itself. Read again, it may have a policy that
		// another server has stored since, which PutPolicies would take for a new one.
		if iama.credentialManager.GetStoreName() == string(credential.StoreTypeFilerEtc) {
			return nil
		}
	}

	// Legacy /etc/iam/policies.json fallback. Credential store wins on
	// conflict (per name / per (user, name) / per (group, name)) so we never
	// produce duplicates.
	legacy, err := iama.readLegacyPolicies()
	if err != nil {
		return err
	}
	for name, doc := range legacy.Policies {
		if _, exists := policies.Policies[name]; !exists {
			policies.Policies[name] = doc
		}
	}
	mergeInlineFallback(&policies.InlinePolicies, legacy.InlinePolicies)
	mergeInlineFallback(&policies.GroupInlinePolicies, legacy.GroupInlinePolicies)
	policies.bundled = &legacy
	return nil
}

// readLegacyPolicies returns the legacy /etc/iam/policies.json bundle, empty if there is none.
func (iama *IamS3ApiConfigure) readLegacyPolicies() (legacy Policies, err error) {
	var buf bytes.Buffer
	err = pb.WithOneOfGrpcFilerClients(false, iama.option.Filers, iama.option.GrpcDialOption, security.FilerAdminToken, func(client filer_pb.SeaweedFilerClient) error {
		return filer.ReadEntry(iama.masterClient, client, filer.IamConfigDirectory, filer.IamPoliciesFile, &buf)
	})
	if err != nil && err != filer_pb.ErrNotFound {
		return legacy, fmt.Errorf("read legacy policies from filer: %w", err)
	}
	if err == filer_pb.ErrNotFound || buf.Len() == 0 {
		return legacy, nil
	}
	if err := json.Unmarshal(buf.Bytes(), &legacy); err != nil {
		return legacy, fmt.Errorf("unmarshal legacy policies: %w", err)
	}
	return legacy, nil
}

// dropLegacyUserPolicies removes the inline policies of a user that is gone from the legacy
// bundle, and reports whether there were any. The credential store does not know the bundle,
// unless it is filer_etc. before runs first, if it is not nil and the bundle has any, while no
// other server can move them into the store.
func (iama *IamS3ApiConfigure) dropLegacyUserPolicies(ctx context.Context, userName string, before func() error) (bool, error) {
	if iama.credentialManager == nil || iama.credentialManager.GetStoreName() == string(credential.StoreTypeFilerEtc) {
		return false, nil
	}
	legacy, err := iama.readLegacyPolicies()
	if err != nil {
		return false, err
	}
	if _, found := legacy.InlinePolicies[userName]; !found {
		return false, nil
	}
	return true, iama.withLegacyPoliciesLock(ctx, func(stillLocked func() error) error {
		if before != nil {
			if err := before(); err != nil {
				return err
			}
			if err := stillLocked(); err != nil {
				return err
			}
		}
		legacy, err := iama.readLegacyPolicies()
		if err != nil {
			return err
		}
		return iama.changeLegacyPolicies(ctx, &Policies{InlinePolicies: policiesByOwner{userName: legacy.InlinePolicies[userName]}}, &Policies{})
	})
}

// loadStoredPolicies returns what the credential store has.
func (iama *IamS3ApiConfigure) loadStoredPolicies(ctx context.Context) (stored *Policies, err error) {
	stored = &Policies{}
	if stored.Policies, err = iama.credentialManager.GetPolicies(ctx); err != nil {
		return nil, fmt.Errorf("load managed policies from credential store: %w", err)
	}
	if stored.InlinePolicies, err = iama.credentialManager.LoadAllInlinePolicies(ctx); err != nil {
		return nil, fmt.Errorf("load user inline policies from credential store: %w", err)
	}
	if stored.GroupInlinePolicies, err = iama.credentialManager.LoadAllGroupInlinePolicies(ctx); err != nil {
		return nil, fmt.Errorf("load group inline policies from credential store: %w", err)
	}
	return stored, nil
}

// PutPolicies persists managed, user-inline, and group-inline policies through
// the credential store as deltas relative to what GetPolicies read from it, so
// that the policies that another server has changed since stay as they are.
// Policies that were not read before replace its current contents. Policies of
// the legacy bundle stay there as long as they are the same: only those that
// change leave it, if nobody else has changed them since.
// For filer_etc the bundle is left alone because filer_etc owns it as its own
// inline-policy backing store (see filer_etc.updateLegacyPoliciesCollection).
// With no credential manager available (a test path), everything is written
// back to the bundle, preserving the pre-refactor behavior.
func (iama *IamS3ApiConfigure) PutPolicies(policies *Policies) (err error) {
	ctx := context.Background()
	if iama.credentialManager != nil && policies.bundled != nil {
		forStore, replaced := policies.withoutBundled()
		if !replaced.isEmpty() {
			return iama.withLegacyPoliciesLock(ctx, func(stillLocked func() error) error {
				if err := iama.checkLegacyPolicies(replaced); err != nil {
					return err
				}
				if err := stillLocked(); err != nil {
					return err
				}
				return iama.putPolicies(ctx, forStore, replaced)
			})
		}
		policies = forStore
	}
	return iama.putPolicies(ctx, policies, &Policies{})
}

// putPolicies does the work of PutPolicies. What is in replaced leaves the legacy bundle.
func (iama *IamS3ApiConfigure) putPolicies(ctx context.Context, policies, replaced *Policies) (err error) {
	if iama.credentialManager == nil {
		legacy := Policies{
			Policies:            policies.Policies,
			InlinePolicies:      policies.InlinePolicies,
			GroupInlinePolicies: policies.GroupInlinePolicies,
		}
		return iama.writeLegacyPolicies(ctx, &legacy)
	}

	stored := policies.stored
	if stored == nil {
		if stored, err = iama.loadStoredPolicies(ctx); err != nil {
			return err
		}
	}

	// Documents from before that the store cannot keep stay in the bundle; a
	// request that brings one is refused by its handler.
	unkept := Policies{Policies: map[string]policy_engine.PolicyDocument{}}

	// Managed delta.
	currentManaged := stored.Policies
	for name, doc := range policies.Policies {
		existing, found := currentManaged[name]
		if !found {
			cErr := iama.credentialManager.CreatePolicy(ctx, name, doc)
			if cErr != nil {
				if status.Code(cErr) == codes.InvalidArgument && !acceptable(doc) {
					unkept.Policies[name] = doc
					continue
				}
				return fmt.Errorf("create policy %s in credential store: %w", name, cErr)
			}
			continue
		}
		if !reflect.DeepEqual(existing, doc) {
			if uErr := iama.credentialManager.UpdatePolicy(ctx, name, doc); uErr != nil {
				return fmt.Errorf("update policy %s in credential store: %w", name, uErr)
			}
		}
	}
	for name := range currentManaged {
		if _, keep := policies.Policies[name]; !keep {
			if dErr := iama.credentialManager.DeletePolicy(ctx, name); dErr != nil {
				return fmt.Errorf("delete policy %s from credential store: %w", name, dErr)
			}
		}
	}

	// User-inline delta. A store that keeps none, such as grpc, only has the actions. The
	// documents from before stay in the bundle, which a filer can use for its own store.
	keepsInline := iama.credentialManager.KeepsInlinePolicies()
	currentInline := stored.InlinePolicies
	for user, desired := range policies.InlinePolicies {
		existing := currentInline[user]
		for name, doc := range desired {
			if prior, found := existing[name]; found && reflect.DeepEqual(prior, doc) {
				continue
			}
			pErr := iama.credentialManager.PutUserInlinePolicy(ctx, user, name, doc)
			if errors.Is(pErr, credential.ErrPolicyNotKept) || pErr == nil && !keepsInline {
				unkept.getOrCreateUserPolicies(user)[name] = doc
			} else if pErr != nil {
				return fmt.Errorf("put inline policy %s/%s in credential store: %w", user, name, pErr)
			}
		}
	}
	for user, existing := range currentInline {
		desired := policies.InlinePolicies[user]
		for name := range existing {
			if _, keep := desired[name]; keep {
				continue
			}
			if dErr := iama.credentialManager.DeleteUserInlinePolicy(ctx, user, name); dErr != nil {
				return fmt.Errorf("delete inline policy %s/%s from credential store: %w", user, name, dErr)
			}
		}
	}

	// Group-inline delta.
	currentGroupInline := stored.GroupInlinePolicies
	for group, desired := range policies.GroupInlinePolicies {
		existing := currentGroupInline[group]
		for name, doc := range desired {
			if prior, found := existing[name]; found && reflect.DeepEqual(prior, doc) {
				continue
			}
			pErr := iama.credentialManager.PutGroupInlinePolicy(ctx, group, name, doc)
			if errors.Is(pErr, credential.ErrGroupPolicyNotKept) {
				unkept.getOrCreateGroupPolicies(group)[name] = doc
			} else if pErr != nil {
				return fmt.Errorf("put group inline policy %s/%s in credential store: %w", group, name, pErr)
			}
		}
	}
	for group, existing := range currentGroupInline {
		desired := policies.GroupInlinePolicies[group]
		for name := range existing {
			if _, keep := desired[name]; keep {
				continue
			}
			if dErr := iama.credentialManager.DeleteGroupInlinePolicy(ctx, group, name); dErr != nil {
				return fmt.Errorf("delete group inline policy %s/%s from credential store: %w", group, name, dErr)
			}
		}
	}

	// filer_etc owns the legacy bundle itself (it's how filer_etc persists
	// inline policies).
	if iama.credentialManager.GetStoreName() == string(credential.StoreTypeFilerEtc) {
		return nil
	}
	return iama.changeLegacyPolicies(ctx, replaced, &unkept)
}

// acceptable reports whether a request could bring this policy.
func acceptable(doc policy_engine.PolicyDocument) bool {
	content, err := json.Marshal(doc)
	if err != nil {
		return false
	}
	text := string(content)
	_, err = GetPolicyDocument(&text)
	return err == nil
}

// writeLegacyPolicies serializes the given Policies struct to the legacy
// /etc/iam/policies.json bundle, for the case without a credential manager.
func (iama *IamS3ApiConfigure) writeLegacyPolicies(ctx context.Context, p *Policies) error {
	b, err := json.Marshal(p)
	if err != nil {
		return fmt.Errorf("marshal legacy policies: %w", err)
	}
	return pb.WithOneOfGrpcFilerClients(false, iama.option.Filers, iama.option.GrpcDialOption, security.FilerAdminToken, func(client filer_pb.SeaweedFilerClient) error {
		return filer.SaveInsideFiler(ctx, client, filer.IamConfigDirectory, filer.IamPoliciesFile, b)
	})
}

// mergeInline overwrites entries in dst with src (credential-store data taking
// precedence over anything already in dst).
func mergeInline(dst *map[string]map[string]policy_engine.PolicyDocument, src map[string]map[string]policy_engine.PolicyDocument) {
	if len(src) == 0 {
		return
	}
	if *dst == nil {
		*dst = make(map[string]map[string]policy_engine.PolicyDocument, len(src))
	}
	for outer, byName := range src {
		bucket := (*dst)[outer]
		if bucket == nil {
			bucket = make(map[string]policy_engine.PolicyDocument, len(byName))
			(*dst)[outer] = bucket
		}
		for name, doc := range byName {
			bucket[name] = doc
		}
	}
}

// mergeInlineFallback fills only entries that are missing in dst — the legacy
// file never overrides whatever the credential store returned.
func mergeInlineFallback(dst *map[string]map[string]policy_engine.PolicyDocument, src map[string]map[string]policy_engine.PolicyDocument) {
	if len(src) == 0 {
		return
	}
	if *dst == nil {
		*dst = make(map[string]map[string]policy_engine.PolicyDocument, len(src))
	}
	for outer, byName := range src {
		bucket := (*dst)[outer]
		if bucket == nil {
			bucket = make(map[string]policy_engine.PolicyDocument, len(byName))
			(*dst)[outer] = bucket
		}
		for name, doc := range byName {
			if _, exists := bucket[name]; !exists {
				bucket[name] = doc
			}
		}
	}
}
