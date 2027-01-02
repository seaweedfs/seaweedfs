package credential

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

var _ CredentialStore = &PropagatingCredentialStore{}
var _ PolicyManager = &PropagatingCredentialStore{}

type propagatingManagedPolicyLoader interface {
	LoadManagedPolicies(ctx context.Context) ([]*iam_pb.Policy, error)
}

type propagatingInlinePolicyLoader interface {
	LoadInlinePolicies(ctx context.Context) (map[string]map[string]policy_engine.PolicyDocument, error)
}

type PropagatingCredentialStore struct {
	CredentialStore
	masterClient   *wdclient.MasterClient
	grpcDialOption grpc.DialOption
}

func NewPropagatingCredentialStore(upstream CredentialStore, masterClient *wdclient.MasterClient, grpcDialOption grpc.DialOption) *PropagatingCredentialStore {
	return &PropagatingCredentialStore{
		CredentialStore: upstream,
		masterClient:    masterClient,
		grpcDialOption:  grpcDialOption,
	}
}

func (s *PropagatingCredentialStore) SetFilerAddressFunc(getFiler func() pb.ServerAddress, grpcDialOption grpc.DialOption) {
	if setter, ok := s.CredentialStore.(FilerAddressSetter); ok {
		setter.SetFilerAddressFunc(getFiler, grpcDialOption)
	}
}

// WithS3InternalAdminAuth sets a fresh Bearer token signed with
// jwt.filer_signing.key on the outgoing context, replacing any it already
// carries, so the S3 gateway's internal gRPC handlers (IAM cache, lifecycle)
// accept the call. With no key configured it is a no-op, matching the S3
// handler's checkAdminAuth. Returns the token's lifetime (0 = no expiry) so
// callers can cap any downstream timeout below it.
func WithS3InternalAdminAuth(ctx context.Context) (context.Context, time.Duration) {
	signingKey := util.GetViper().GetString("jwt.filer_signing.key")
	if signingKey == "" {
		return ctx, 0
	}
	expiresAfterSec := util.GetViper().GetInt("jwt.filer_signing.expires_after_seconds")
	token := security.GenJwtForFilerAdmin(security.SigningKey(signingKey), expiresAfterSec)
	if token == "" {
		return ctx, 0
	}
	md, _ := metadata.FromOutgoingContext(ctx)
	md = md.Copy()
	md.Set("authorization", security.BearerPrefix+string(token))
	return metadata.NewOutgoingContext(ctx, md), time.Duration(expiresAfterSec) * time.Second
}

// WithListedS3AdminAuth is WithS3InternalAdminAuth for a call to an S3 server that
// the master listed: no other server accepts the token. The gateway knows only the
// address it registered, so a configured one needs WithS3InternalAdminAuth.
func WithListedS3AdminAuth(ctx context.Context) (context.Context, time.Duration) {
	signingKey := security.SigningKey(util.GetViper().GetString("jwt.filer_signing.key"))
	if len(signingKey) == 0 {
		return ctx, 0
	}
	expiresAfterSec := util.GetViper().GetInt("jwt.filer_signing.expires_after_seconds")
	return security.WithPeerTokenSigner(ctx, func(address string) security.EncodedJwt {
		return security.GenJwtForFilerPeer(signingKey, expiresAfterSec, address)
	}), time.Duration(expiresAfterSec) * time.Second
}

func (s *PropagatingCredentialStore) propagateChange(ctx context.Context, fn func(context.Context, s3_pb.SeaweedS3IamCacheClient) error) {
	if s.masterClient == nil {
		return
	}
	// The change is stored: a client that leaves does not keep it from the S3 servers.
	ctx = context.WithoutCancel(ctx)

	// List S3 servers. The IAM API holds its lock meanwhile, so it may not wait for a master for ever.
	listCtx, cancelList := context.WithTimeout(ctx, 30*time.Second)
	defer cancelList()
	var s3Servers []string
	err := s.masterClient.WithClient(listCtx, false, func(client master_pb.SeaweedClient) error {
		glog.V(4).Infof("IAM: listing S3 servers (FilerGroup: '%s')", s.masterClient.FilerGroup)
		resp, err := client.ListClusterNodes(listCtx, &master_pb.ListClusterNodesRequest{
			ClientType: cluster.S3Type,
			FilerGroup: s.masterClient.FilerGroup,
		})
		if err != nil {
			glog.Warningf("failed to list S3 servers: %v", err)
			return err
		}
		for _, node := range resp.ClusterNodes {
			s3Servers = append(s3Servers, node.Address)
		}

		return nil
	})
	if err != nil {
		glog.Warningf("failed to list s3 servers via master client: %v", err)
		return
	}
	glog.V(1).Infof("IAM: propagating change to %d S3 servers: %v", len(s3Servers), s3Servers)

	var wg sync.WaitGroup
	for _, server := range s3Servers {
		wg.Add(1)
		go func(server string) {
			defer wg.Done()
			if err := inTurn(server, func() error { return s.tellServer(ctx, server, fn) }); err != nil {
				glog.Warningf("failed to propagate change to s3 server %s: %v", server, err)
			}
		}(server)
	}
	wg.Wait()
}

const propagateTimeout = 10 * time.Second

// s3ServerTurns has an s3ServerTurn for each S3 server address.
var s3ServerTurns sync.Map

type s3ServerTurn struct {
	taken      chan struct{} // who has put a value into it tells the server of a change
	unanswered bool          // the last change got no answer; guarded by taken
}

// inTurn runs fn, which reads what is stored and sends it, when no other change of this
// process is on its way to the server. What was read before a change can not arrive after it.
// A change that has waited for long is given up, but only if the server does not answer.
func inTurn(server string, fn func() error) error {
	value, _ := s3ServerTurns.LoadOrStore(server, &s3ServerTurn{taken: make(chan struct{}, 1)})
	turn := value.(*s3ServerTurn)
	started := time.Now()
	turn.taken <- struct{}{} // each turn ends within propagateTimeout
	defer func() { <-turn.taken }()
	if waited := time.Since(started); turn.unanswered && waited >= 2*propagateTimeout {
		return fmt.Errorf("no answer to the changes before, for %v", waited)
	}
	err := fn()
	turn.unanswered = errors.Is(err, errNoAnswer)
	return err
}

// errNoAnswer is for a change that the server has not confirmed in time. A store that could not
// be read in time is not the fault of the server.
var errNoAnswer = errors.New("no answer in time")

// timeToRead leaves half of the time of ctx for sending what was read.
func timeToRead(ctx context.Context) (context.Context, context.CancelFunc) {
	deadline, ok := ctx.Deadline()
	if !ok {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, time.Until(deadline)/2)
}

func (s *PropagatingCredentialStore) tellServer(ctx context.Context, server string, fn func(context.Context, s3_pb.SeaweedS3IamCacheClient) error) error {
	// The token is signed when the change is sent, so that waiting does not burn its lifetime.
	// Stay below its expiry: a slower peer would see an expired token.
	authedCtx, tokenTTL := WithListedS3AdminAuth(ctx)
	timeout := propagateTimeout
	if tokenTTL > 0 {
		timeout = min(timeout, tokenTTL)
	}
	sendCtx, cancel := context.WithTimeout(authedCtx, timeout)
	defer cancel()
	err := pb.WithGrpcClient(context.Background(), false, 0, func(conn *grpc.ClientConn) error {
		glog.V(4).Infof("IAM: successfully connected to S3 server %s for propagation", server)
		return fn(sendCtx, s3_pb.NewSeaweedS3IamCacheClient(conn))
	}, server, false, s.grpcDialOption)
	if err != nil && sendCtx.Err() != nil {
		return fmt.Errorf("%w: %w", errNoAnswer, err)
	}
	return err
}

func (s *PropagatingCredentialStore) AttachUserPolicy(ctx context.Context, username string, policyName string) error {
	glog.V(4).Infof("IAM: PropagatingCredentialStore.AttachUserPolicy %s -> %s", username, policyName)
	if err := s.CredentialStore.AttachUserPolicy(ctx, username, policyName); err != nil {
		return err
	}
	s.propagateUsers(ctx, false, username)
	return nil
}

func (s *PropagatingCredentialStore) DetachUserPolicy(ctx context.Context, username string, policyName string) error {
	glog.V(4).Infof("IAM: PropagatingCredentialStore.DetachUserPolicy %s -> %s", username, policyName)
	if err := s.CredentialStore.DetachUserPolicy(ctx, username, policyName); err != nil {
		return err
	}
	s.propagateUsers(ctx, false, username)
	return nil
}

func (s *PropagatingCredentialStore) ListAttachedUserPolicies(ctx context.Context, username string) ([]string, error) {
	return s.CredentialStore.ListAttachedUserPolicies(ctx, username)
}

// SaveConfiguration overrides the embedded CredentialStore.SaveConfiguration
// so bulk identity / group updates also push to running S3 caches. The IAM
// API flow ends each handler with SaveConfiguration after recomputing
// identity.Actions (the legacy authorization field), so reusing PutIdentity
// here is what keeps inline-policy changes visible to S3 servers without
// requiring a restart. We diff against the prior store state so deletions
// also fan out (RemoveIdentity / RemoveGroup); without the diff a postgres
// user who got pruned by SaveConfiguration would linger in the S3 cache.
func (s *PropagatingCredentialStore) SaveConfiguration(ctx context.Context, config *iam_pb.S3ApiConfiguration) error {
	priorUsers, priorErr := s.CredentialStore.ListUsers(ctx)
	if priorErr != nil {
		glog.V(1).Infof("failed to list users before SaveConfiguration; skipping deletion propagation: %v", priorErr)
		priorUsers = nil
	}
	priorGroups, gPriorErr := s.CredentialStore.ListGroups(ctx)
	if gPriorErr != nil {
		glog.V(1).Infof("failed to list groups before SaveConfiguration; skipping deletion propagation: %v", gPriorErr)
		priorGroups = nil
	}

	if err := s.CredentialStore.SaveConfiguration(ctx, config); err != nil {
		return err
	}

	s.propagateChange(ctx, func(tx context.Context, client s3_pb.SeaweedS3IamCacheClient) error {
		// As it is stored by now, see propagateUsers.
		readCtx, cancel := timeToRead(tx)
		defer cancel()
		stored, err := s.CredentialStore.LoadConfiguration(readCtx)
		if err != nil {
			stored = config
		}
		// One that cannot be told does not keep the others from the server.
		var errs []error
		keptUsers := make(map[string]struct{}, len(stored.Identities))
		for _, ident := range stored.Identities {
			if ident == nil {
				continue
			}
			keptUsers[ident.Name] = struct{}{}
			if _, err := client.PutIdentity(tx, &iam_pb.PutIdentityRequest{Identity: ident}); err != nil {
				errs = append(errs, fmt.Errorf("user %s: %w", ident.Name, err))
			}
		}
		keptGroups := make(map[string]struct{}, len(stored.Groups))
		for _, g := range stored.Groups {
			if g == nil {
				continue
			}
			keptGroups[g.Name] = struct{}{}
			if _, err := client.PutGroup(tx, &iam_pb.PutGroupRequest{Group: g}); err != nil {
				errs = append(errs, fmt.Errorf("group %s: %w", g.Name, err))
			}
		}
		for _, name := range priorUsers {
			if _, kept := keptUsers[name]; kept {
				continue
			}
			if _, err := client.RemoveIdentity(tx, &iam_pb.RemoveIdentityRequest{Username: name}); err != nil {
				errs = append(errs, fmt.Errorf("removed user %s: %w", name, err))
			}
		}
		for _, name := range priorGroups {
			if _, kept := keptGroups[name]; kept {
				continue
			}
			if _, err := client.RemoveGroup(tx, &iam_pb.RemoveGroupRequest{GroupName: name}); err != nil {
				errs = append(errs, fmt.Errorf("removed group %s: %w", name, err))
			}
		}
		return errors.Join(errs...)
	})
	return nil
}

func (s *PropagatingCredentialStore) CreateUser(ctx context.Context, identity *iam_pb.Identity) error {
	glog.V(4).Infof("IAM: PropagatingCredentialStore.CreateUser %s", identity.GetName())
	if err := s.CredentialStore.CreateUser(ctx, identity); err != nil {
		return err
	}
	s.propagateUsers(ctx, false, identity.GetName())
	return nil
}

func (s *PropagatingCredentialStore) UpdateUser(ctx context.Context, username string, identity *iam_pb.Identity) error {
	glog.V(4).Infof("IAM: PropagatingCredentialStore.UpdateUser %s", username)
	if err := s.CredentialStore.UpdateUser(ctx, username, identity); err != nil {
		return err
	}
	s.propagateUsers(ctx, false, identity.GetName(), username)
	return nil
}

func (s *PropagatingCredentialStore) ChangeUser(ctx context.Context, username string, change func(identity *iam_pb.Identity) error) error {
	glog.V(4).Infof("IAM: PropagatingCredentialStore.ChangeUser %s", username)
	if err := changeUser(ctx, s.CredentialStore, username, change); err != nil {
		return err
	}
	s.propagateUsers(ctx, false, username)
	return nil
}

func (s *PropagatingCredentialStore) DeleteUser(ctx context.Context, username string) error {
	glog.V(4).Infof("IAM: PropagatingCredentialStore.DeleteUser %s", username)
	if err := s.CredentialStore.DeleteUser(ctx, username); err != nil {
		return err
	}
	s.propagateUsers(ctx, true, username)
	return nil
}

func (s *PropagatingCredentialStore) CreateAccessKey(ctx context.Context, username string, credential *iam_pb.Credential) error {
	if err := s.CredentialStore.CreateAccessKey(ctx, username, credential); err != nil {
		return err
	}
	s.propagateUsers(ctx, false, username)
	return nil
}

func (s *PropagatingCredentialStore) DeleteAccessKey(ctx context.Context, username string, accessKey string) error {
	if err := s.CredentialStore.DeleteAccessKey(ctx, username, accessKey); err != nil {
		return err
	}
	s.propagateUsers(ctx, false, username)
	return nil
}

func (s *PropagatingCredentialStore) PutPolicy(ctx context.Context, name string, document policy_engine.PolicyDocument) error {
	glog.V(4).Infof("IAM: PropagatingCredentialStore.PutPolicy %s", name)
	if err := s.CredentialStore.PutPolicy(ctx, name, document); err != nil {
		return err
	}
	s.propagatePolicy(ctx, false, name)
	return nil
}

func (s *PropagatingCredentialStore) DeletePolicy(ctx context.Context, name string) error {
	glog.V(4).Infof("IAM: PropagatingCredentialStore.DeletePolicy %s", name)
	if err := s.CredentialStore.DeletePolicy(ctx, name); err != nil {
		return err
	}
	s.propagatePolicy(ctx, true, name)
	return nil
}

func (s *PropagatingCredentialStore) ListPolicyNames(ctx context.Context) ([]string, error) {
	return s.CredentialStore.ListPolicyNames(ctx)
}

func (s *PropagatingCredentialStore) LoadManagedPolicies(ctx context.Context) ([]*iam_pb.Policy, error) {
	if loader, ok := s.CredentialStore.(propagatingManagedPolicyLoader); ok {
		return loader.LoadManagedPolicies(ctx)
	}

	policies, err := s.CredentialStore.GetPolicies(ctx)
	if err != nil {
		return nil, err
	}

	managedPolicies := make([]*iam_pb.Policy, 0, len(policies))
	for name, policyDocument := range policies {
		content, err := json.Marshal(policyDocument)
		if err != nil {
			return nil, err
		}
		managedPolicies = append(managedPolicies, &iam_pb.Policy{
			Name:    name,
			Content: string(content),
		})
	}

	return managedPolicies, nil
}

func (s *PropagatingCredentialStore) LoadInlinePolicies(ctx context.Context) (map[string]map[string]policy_engine.PolicyDocument, error) {
	if loader, ok := s.CredentialStore.(propagatingInlinePolicyLoader); ok {
		return loader.LoadInlinePolicies(ctx)
	}
	return nil, nil
}

func (s *PropagatingCredentialStore) PutUserInlinePolicy(ctx context.Context, userName, policyName string, document policy_engine.PolicyDocument) error {
	if store, ok := s.CredentialStore.(InlinePolicyStore); ok {
		if err := store.PutUserInlinePolicy(ctx, userName, policyName, document); err != nil {
			return err
		}
		s.propagateUsers(ctx, false, userName)
		return nil
	}
	return unkeptPolicyError(document)
}

func (s *PropagatingCredentialStore) GetUserInlinePolicy(ctx context.Context, userName, policyName string) (*policy_engine.PolicyDocument, error) {
	if store, ok := s.CredentialStore.(InlinePolicyStore); ok {
		return store.GetUserInlinePolicy(ctx, userName, policyName)
	}
	return nil, nil
}

func (s *PropagatingCredentialStore) DeleteUserInlinePolicy(ctx context.Context, userName, policyName string) error {
	if store, ok := s.CredentialStore.(InlinePolicyStore); ok {
		if err := store.DeleteUserInlinePolicy(ctx, userName, policyName); err != nil {
			return err
		}
		s.propagateUsers(ctx, false, userName)
	}
	return nil
}

func (s *PropagatingCredentialStore) ListUserInlinePolicies(ctx context.Context, userName string) ([]string, error) {
	if store, ok := s.CredentialStore.(InlinePolicyStore); ok {
		return store.ListUserInlinePolicies(ctx, userName)
	}
	return nil, nil
}

func (s *PropagatingCredentialStore) PutGroupInlinePolicy(ctx context.Context, groupName, policyName string, document policy_engine.PolicyDocument) error {
	if store, ok := s.CredentialStore.(GroupInlinePolicyStore); ok {
		if err := store.PutGroupInlinePolicy(ctx, groupName, policyName, document); err != nil {
			return err
		}
		s.propagateGroup(ctx, false, groupName)
		return nil
	}
	return unkeptPolicyError(document)
}

// propagateUsers tells the S3 servers of users that have changed, as they are stored by then:
// listing the servers can take a while, and another server may have changed the user meanwhile.
// The servers read the inline policies and the service accounts of a user when they get it.
// A user that was deleted counts as gone if the store cannot be read.
func (s *PropagatingCredentialStore) propagateUsers(ctx context.Context, deleted bool, usernames ...string) {
	usernames = slices.Compact(usernames)
	if len(usernames) == 0 {
		return
	}
	s.propagateChange(ctx, func(tx context.Context, client s3_pb.SeaweedS3IamCacheClient) error {
		var errs []error
		for _, username := range usernames {
			if err := s.tellUser(tx, client, deleted, username); err != nil {
				errs = append(errs, fmt.Errorf("user %s: %w", username, err))
			}
		}
		return errors.Join(errs...)
	})
}

func (s *PropagatingCredentialStore) tellUser(ctx context.Context, client s3_pb.SeaweedS3IamCacheClient, deleted bool, username string) error {
	readCtx, cancel := timeToRead(ctx)
	defer cancel()
	identity, err := s.CredentialStore.GetUser(readCtx, username)
	if err == nil {
		_, err = client.PutIdentity(ctx, &iam_pb.PutIdentityRequest{Identity: identity})
	} else if deleted || errors.Is(err, ErrUserNotFound) {
		_, err = client.RemoveIdentity(ctx, &iam_pb.RemoveIdentityRequest{Username: username})
	}
	return err
}

// propagateGroup tells the S3 servers of a group that has changed, as propagateUsers does.
func (s *PropagatingCredentialStore) propagateGroup(ctx context.Context, deleted bool, groupName string) {
	s.propagateChange(ctx, func(tx context.Context, client s3_pb.SeaweedS3IamCacheClient) error {
		if err := s.tellGroup(tx, client, deleted, groupName); err != nil {
			return fmt.Errorf("group %s: %w", groupName, err)
		}
		return nil
	})
}

func (s *PropagatingCredentialStore) tellGroup(ctx context.Context, client s3_pb.SeaweedS3IamCacheClient, deleted bool, groupName string) error {
	readCtx, cancel := timeToRead(ctx)
	defer cancel()
	group, err := s.CredentialStore.GetGroup(readCtx, groupName)
	if err == nil {
		_, err = client.PutGroup(ctx, &iam_pb.PutGroupRequest{Group: group})
	} else if deleted || errors.Is(err, ErrGroupNotFound) {
		_, err = client.RemoveGroup(ctx, &iam_pb.RemoveGroupRequest{GroupName: groupName})
	}
	return err
}

// propagatePolicy tells the S3 servers of a policy that has changed, as propagateUsers does.
func (s *PropagatingCredentialStore) propagatePolicy(ctx context.Context, deleted bool, name string) {
	s.propagateChange(ctx, func(tx context.Context, client s3_pb.SeaweedS3IamCacheClient) error {
		if err := s.tellPolicy(tx, client, deleted, name); err != nil {
			return fmt.Errorf("policy %s: %w", name, err)
		}
		return nil
	})
}

func (s *PropagatingCredentialStore) tellPolicy(ctx context.Context, client s3_pb.SeaweedS3IamCacheClient, deleted bool, name string) error {
	readCtx, cancel := timeToRead(ctx)
	defer cancel()
	document, err := s.CredentialStore.GetPolicy(readCtx, name)
	if err != nil && !deleted {
		return err
	}
	if err != nil || document == nil {
		_, err = client.DeletePolicy(ctx, &iam_pb.DeletePolicyRequest{Name: name})
		return err
	}
	content, err := json.Marshal(document)
	if err != nil {
		return err
	}
	_, err = client.PutPolicy(ctx, &iam_pb.PutPolicyRequest{Name: name, Content: string(content)})
	return err
}

func (s *PropagatingCredentialStore) GetGroupInlinePolicy(ctx context.Context, groupName, policyName string) (*policy_engine.PolicyDocument, error) {
	if store, ok := s.CredentialStore.(GroupInlinePolicyStore); ok {
		return store.GetGroupInlinePolicy(ctx, groupName, policyName)
	}
	return nil, nil
}

func (s *PropagatingCredentialStore) DeleteGroupInlinePolicy(ctx context.Context, groupName, policyName string) error {
	if store, ok := s.CredentialStore.(GroupInlinePolicyStore); ok {
		if err := store.DeleteGroupInlinePolicy(ctx, groupName, policyName); err != nil {
			return err
		}
		s.propagateGroup(ctx, false, groupName)
	}
	return nil
}

func (s *PropagatingCredentialStore) ListGroupInlinePolicies(ctx context.Context, groupName string) ([]string, error) {
	if store, ok := s.CredentialStore.(GroupInlinePolicyStore); ok {
		return store.ListGroupInlinePolicies(ctx, groupName)
	}
	return nil, nil
}

func (s *PropagatingCredentialStore) LoadGroupInlinePolicies(ctx context.Context) (map[string]map[string]policy_engine.PolicyDocument, error) {
	if loader, ok := s.CredentialStore.(GroupInlinePoliciesLoader); ok {
		return loader.LoadGroupInlinePolicies(ctx)
	}
	return nil, nil
}

func (s *PropagatingCredentialStore) CreatePolicy(ctx context.Context, name string, document policy_engine.PolicyDocument) error {
	if pm, ok := s.CredentialStore.(PolicyManager); ok {
		if err := pm.CreatePolicy(ctx, name, document); err != nil {
			return err
		}
	} else {
		if err := s.CredentialStore.PutPolicy(ctx, name, document); err != nil {
			return err
		}
	}
	s.propagatePolicy(ctx, false, name)
	return nil
}

func (s *PropagatingCredentialStore) CreatePolicyWithDetails(ctx context.Context, name string, document policy_engine.PolicyDocument, details PolicyDetails) error {
	store, ok := s.CredentialStore.(PolicyDetailsStore)
	if !ok {
		return s.CreatePolicy(ctx, name, document)
	}
	if err := store.CreatePolicyWithDetails(ctx, name, document, details); err != nil {
		return err
	}
	s.propagatePolicy(ctx, false, name)
	return nil
}

func (s *PropagatingCredentialStore) GetPolicyDetails(ctx context.Context, name string) (PolicyDetails, error) {
	return getPolicyDetails(ctx, s.CredentialStore, name)
}

func (s *PropagatingCredentialStore) ChangePolicyDetails(ctx context.Context, name string, change func(details *PolicyDetails) error) error {
	return changePolicyDetails(ctx, s.CredentialStore, name, change)
}

func (s *PropagatingCredentialStore) UpdatePolicy(ctx context.Context, name string, document policy_engine.PolicyDocument) error {
	if pm, ok := s.CredentialStore.(PolicyManager); ok {
		if err := pm.UpdatePolicy(ctx, name, document); err != nil {
			return err
		}
	} else {
		if err := s.CredentialStore.PutPolicy(ctx, name, document); err != nil {
			return err
		}
	}
	s.propagatePolicy(ctx, false, name)
	return nil
}

func (s *PropagatingCredentialStore) CreateServiceAccount(ctx context.Context, sa *iam_pb.ServiceAccount) error {
	glog.V(4).Infof("IAM: PropagatingCredentialStore.CreateServiceAccount %s (parent: %s)", sa.GetId(), sa.GetParentUser())
	if err := s.CredentialStore.CreateServiceAccount(ctx, sa); err != nil {
		return err
	}
	s.propagateUsers(ctx, false, sa.GetParentUser())
	return nil
}

func (s *PropagatingCredentialStore) UpdateServiceAccount(ctx context.Context, id string, sa *iam_pb.ServiceAccount) error {
	// The one that it belongs to until now loses its key.
	parents := append(s.parentsOfServiceAccount(ctx, id), sa.GetParentUser())
	if err := s.CredentialStore.UpdateServiceAccount(ctx, id, sa); err != nil {
		return err
	}
	s.propagateUsers(ctx, false, parents...)
	return nil
}

// parentsOfServiceAccount returns who may have the key of a service account. If it cannot be
// read, its id tells for whom it was created.
func (s *PropagatingCredentialStore) parentsOfServiceAccount(ctx context.Context, id string) []string {
	sa, err := s.CredentialStore.GetServiceAccount(ctx, id)
	if err == nil {
		return []string{sa.GetParentUser()}
	}
	if errors.Is(err, ErrServiceAccountNotFound) || ValidateServiceAccountId(id) != nil {
		return nil
	}
	return []string{strings.Split(id, ":")[1]}
}

func (s *PropagatingCredentialStore) DeleteServiceAccount(ctx context.Context, id string) error {
	parents := s.parentsOfServiceAccount(ctx, id)
	if err := s.CredentialStore.DeleteServiceAccount(ctx, id); err != nil {
		return err
	}
	s.propagateUsers(ctx, false, parents...)
	return nil
}

func (s *PropagatingCredentialStore) CreateGroup(ctx context.Context, group *iam_pb.Group) error {
	if group != nil {
		glog.V(4).Infof("IAM: PropagatingCredentialStore.CreateGroup %s", group.GetName())
	}
	if err := s.CredentialStore.CreateGroup(ctx, group); err != nil {
		return err
	}
	s.propagateGroup(ctx, false, group.GetName())
	return nil
}

func (s *PropagatingCredentialStore) GetGroup(ctx context.Context, groupName string) (*iam_pb.Group, error) {
	return s.CredentialStore.GetGroup(ctx, groupName)
}

func (s *PropagatingCredentialStore) DeleteGroup(ctx context.Context, groupName string) error {
	glog.V(4).Infof("IAM: PropagatingCredentialStore.DeleteGroup %s", groupName)
	if err := s.CredentialStore.DeleteGroup(ctx, groupName); err != nil {
		return err
	}
	s.propagateGroup(ctx, true, groupName)
	return nil
}

func (s *PropagatingCredentialStore) ListGroups(ctx context.Context) ([]string, error) {
	return s.CredentialStore.ListGroups(ctx)
}

func (s *PropagatingCredentialStore) UpdateGroup(ctx context.Context, group *iam_pb.Group) error {
	if group != nil {
		glog.V(4).Infof("IAM: PropagatingCredentialStore.UpdateGroup %s", group.GetName())
	}
	if err := s.CredentialStore.UpdateGroup(ctx, group); err != nil {
		return err
	}
	s.propagateGroup(ctx, false, group.GetName())
	return nil
}

func (s *PropagatingCredentialStore) ChangeGroup(ctx context.Context, groupName string, change func(group *iam_pb.Group) error) error {
	glog.V(4).Infof("IAM: PropagatingCredentialStore.ChangeGroup %s", groupName)
	if err := changeGroup(ctx, s.CredentialStore, groupName, change); err != nil {
		return err
	}
	s.propagateGroup(ctx, false, groupName)
	return nil
}
