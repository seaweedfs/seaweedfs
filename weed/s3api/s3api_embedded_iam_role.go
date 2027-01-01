package s3api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go/service/iam"
	iamlib "github.com/seaweedfs/seaweedfs/weed/iam"
	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
)

// Role IAM actions handled by this file.
const (
	actionCreateRole               = "CreateRole"
	actionGetRole                  = "GetRole"
	actionListRoles                = "ListRoles"
	actionDeleteRole               = "DeleteRole"
	actionUpdateAssumeRolePolicy   = "UpdateAssumeRolePolicy"
	actionUpdateRole               = "UpdateRole"
	actionUpdateRoleDescription    = "UpdateRoleDescription"
	actionAttachRolePolicy         = "AttachRolePolicy"
	actionDetachRolePolicy         = "DetachRolePolicy"
	actionListAttachedRolePolicies = "ListAttachedRolePolicies"
	actionListRolePolicies         = "ListRolePolicies"
	actionPutRolePolicy            = "PutRolePolicy"
	actionGetRolePolicy            = "GetRolePolicy"
	actionDeleteRolePolicy         = "DeleteRolePolicy"
	actionTagRole                  = "TagRole"
	actionUntagRole                = "UntagRole"
	actionListRoleTags             = "ListRoleTags"

	actionListInstanceProfilesForRole = "ListInstanceProfilesForRole"
)

// isRoleAction reports whether an action belongs to the role family.
func isRoleAction(action string) bool {
	switch action {
	case actionCreateRole, actionGetRole, actionListRoles, actionDeleteRole,
		actionUpdateAssumeRolePolicy, actionUpdateRole, actionUpdateRoleDescription,
		actionAttachRolePolicy, actionDetachRolePolicy, actionListAttachedRolePolicies,
		actionListRolePolicies, actionPutRolePolicy, actionGetRolePolicy, actionDeleteRolePolicy,
		actionTagRole, actionUntagRole, actionListRoleTags, actionListInstanceProfilesForRole:
		return true
	default:
		return false
	}
}

// dispatchRoleAction handles the role IAM actions. Roles live in the IAM
// manager's role store, not in S3ApiConfiguration, so like the OIDC provider
// actions they are dispatched before the configuration load. The boolean
// reports whether the action was recognised.
func (e *EmbeddedIamApi) dispatchRoleAction(ctx context.Context, values url.Values) (iamlib.RequestIDSetter, *iamError, bool) {
	if !isRoleAction(values.Get("Action")) {
		return nil, nil, false
	}
	mgr := e.oidcIAMManager()
	if mgr == nil {
		return nil, &iamError{Code: iam.ErrCodeServiceFailureException, Error: errors.New("role store not configured: start the S3 server with an IAM config")}, true
	}

	switch values.Get("Action") {
	case actionCreateRole:
		resp, err := e.createRole(ctx, mgr, values)
		return resp, err, true
	case actionGetRole:
		resp, err := e.getRole(ctx, mgr, values)
		return resp, err, true
	case actionListRoles:
		resp, err := e.listRoles(ctx, mgr, values)
		return resp, err, true
	case actionDeleteRole:
		resp, err := e.deleteRole(ctx, mgr, values)
		return resp, err, true
	case actionUpdateAssumeRolePolicy:
		resp, err := e.updateAssumeRolePolicy(ctx, mgr, values)
		return resp, err, true
	case actionUpdateRole:
		_, err := e.updateRoleSettings(ctx, mgr, values)
		return &iamlib.UpdateRoleResponse{}, err, true
	case actionUpdateRoleDescription:
		resp, err := e.updateRoleDescription(ctx, mgr, values)
		return resp, err, true
	case actionAttachRolePolicy:
		resp, err := e.attachRolePolicy(ctx, mgr, values)
		return resp, err, true
	case actionDetachRolePolicy:
		resp, err := e.detachRolePolicy(ctx, mgr, values)
		return resp, err, true
	case actionListAttachedRolePolicies:
		resp, err := e.listAttachedRolePolicies(ctx, mgr, values)
		return resp, err, true
	case actionListRolePolicies:
		resp, err := e.listRolePolicies(ctx, mgr, values)
		return resp, err, true
	case actionPutRolePolicy:
		resp, err := e.putRolePolicy(ctx, mgr, values)
		return resp, err, true
	case actionGetRolePolicy:
		resp, err := e.getRolePolicy(ctx, mgr, values)
		return resp, err, true
	case actionDeleteRolePolicy:
		resp, err := e.deleteRolePolicy(ctx, mgr, values)
		return resp, err, true
	case actionTagRole:
		resp, err := e.tagRole(ctx, mgr, values)
		return resp, err, true
	case actionUntagRole:
		resp, err := e.untagRole(ctx, mgr, values)
		return resp, err, true
	case actionListRoleTags:
		resp, err := e.listRoleTags(ctx, mgr, values)
		return resp, err, true
	case actionListInstanceProfilesForRole:
		resp, err := e.listInstanceProfilesForRole(ctx, mgr, values)
		return resp, err, true
	}
	return nil, nil, false
}

// parseTrustPolicy decodes and validates an AssumeRolePolicyDocument.
func parseTrustPolicy(document string) (*policy.PolicyDocument, *iamError) {
	if strings.TrimSpace(document) == "" {
		return nil, &iamError{Code: iam.ErrCodeInvalidInputException, Error: errors.New("AssumeRolePolicyDocument is required")}
	}
	var submitted policy.SubmittedPolicy
	if err := json.Unmarshal([]byte(document), &submitted); err != nil {
		return nil, &iamError{Code: iam.ErrCodeMalformedPolicyDocumentException, Error: fmt.Errorf("parse trust policy: %w", err)}
	}
	if err := policy.ValidateTrustPolicyDocument(&submitted.PolicyDocument); err != nil {
		return nil, &iamError{Code: iam.ErrCodeMalformedPolicyDocumentException, Error: err}
	}
	return &submitted.PolicyDocument, nil
}

// requireRole loads the named role, mapping a missing role to NoSuchEntity.
func requireRole(ctx context.Context, mgr *integration.IAMManager, values url.Values) (*integration.RoleDefinition, *iamError) {
	name := strings.TrimSpace(values.Get("RoleName"))
	if name == "" {
		return nil, &iamError{Code: iam.ErrCodeInvalidInputException, Error: errors.New("RoleName is required")}
	}
	role, err := mgr.GetRole(ctx, name)
	if errors.Is(err, integration.ErrRoleNotFound) || (err == nil && role == nil) {
		return nil, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("role %s not found", name)}
	}
	if err != nil {
		return nil, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
	return role, nil
}

// requireMutableRole is requireRole for actions that change or delete the
// role. A role loaded from the IAM config file is reloaded from it at every
// start, so a change made through the API would be silently reverted; it is
// refused instead.
func requireMutableRole(ctx context.Context, mgr *integration.IAMManager, values url.Values) (*integration.RoleDefinition, *iamError) {
	role, iamErr := requireRole(ctx, mgr, values)
	if iamErr != nil {
		return nil, iamErr
	}
	if role.Source == integration.RoleSourceStaticConfig {
		return nil, &iamError{Code: iam.ErrCodeUnmodifiableEntityException, Error: fmt.Errorf("role %s is defined in the IAM config file; change it there", role.RoleName)}
	}
	return role, nil
}

// errRoleUpdateRefused aborts a RoleStore update whose refusal the handler
// has already recorded as an iamError.
var errRoleUpdateRefused = errors.New("role update refused")

// updateRole applies change to the named role through the role store's atomic
// update, so a concurrent change on another server is neither lost nor
// written over a delete. change sees the current role and returns an iamError
// to refuse; a missing role is NoSuchEntity and a config-file role is
// UnmodifiableEntity, as requireMutableRole reports them.
func updateRole(ctx context.Context, mgr *integration.IAMManager, name string, change func(role *integration.RoleDefinition) *iamError) *iamError {
	var refused *iamError
	err := mgr.UpdateRole(ctx, name, func(current *integration.RoleDefinition) (*integration.RoleDefinition, error) {
		if current == nil {
			refused = &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("role %s not found", name)}
			return nil, errRoleUpdateRefused
		}
		if refused = change(current); refused != nil {
			return nil, errRoleUpdateRefused
		}
		return current, nil
	})
	return roleWriteError(err, refused)
}

// roleWriteError maps a role store write's outcome to the IAM error to
// report: the handler's own refusal, else the store's error by kind. A write
// that failed for another reason is a service failure, which clients retry.
func roleWriteError(err error, refused *iamError) *iamError {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, errRoleUpdateRefused) && refused != nil:
		return refused
	case errors.Is(err, integration.ErrRoleStatic):
		return &iamError{Code: iam.ErrCodeUnmodifiableEntityException, Error: fmt.Errorf("%w; change it there", err)}
	case errors.Is(err, integration.ErrRoleExists):
		return &iamError{Code: iam.ErrCodeEntityAlreadyExistsException, Error: err}
	default:
		return &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
}

// roleID is the role's stored ID. A role stored before IDs were recorded has
// none; it is reported with the ID StaticRoleID derives for it.
func roleID(role *integration.RoleDefinition) string {
	if role.RoleId != "" {
		return role.RoleId
	}
	return integration.StaticRoleID(role)
}

func toIAMRole(role *integration.RoleDefinition) iamlib.IAMRole {
	out := iamlib.IAMRole{
		Path:               "/",
		RoleName:           role.RoleName,
		RoleId:             roleID(role),
		Arn:                role.RoleArn,
		Description:        role.Description,
		MaxSessionDuration: role.MaxSessionDuration,
		Tags:               userTags(role.Tags),
	}
	if !role.CreatedAt.IsZero() {
		out.CreateDate = role.CreatedAt.UTC().Format(time.RFC3339)
	}
	if role.TrustPolicy != nil {
		if doc, err := json.Marshal(role.TrustPolicy); err == nil {
			// AWS returns the document URL-encoded.
			out.AssumeRolePolicyDocument = url.PathEscape(iamlib.PolicyDocumentText(doc))
		}
	}
	return out
}

// setRoleSettings sets the description and the longest session of a role, each of
// them if the request has it.
func setRoleSettings(role *integration.RoleDefinition, values url.Values) *iamError {
	if values.Has("Description") {
		role.Description = values.Get("Description")
		if utf8.RuneCountInString(role.Description) > MaxDescriptionLength {
			return &iamError{Code: "ValidationError", Error: fmt.Errorf("the description has more than %d characters", MaxDescriptionLength)}
		}
	}
	if raw := values.Get("MaxSessionDuration"); raw != "" {
		seconds, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			return &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("MaxSessionDuration: %w", err)}
		}
		if err := integration.ValidateMaxSessionDuration(seconds); err != nil {
			return &iamError{Code: iam.ErrCodeInvalidInputException, Error: err}
		}
		role.MaxSessionDuration = seconds
	}
	return nil
}

func (e *EmbeddedIamApi) createRole(ctx context.Context, mgr *integration.IAMManager, values url.Values) (*iamlib.CreateRoleResponse, *iamError) {
	name := strings.TrimSpace(values.Get("RoleName"))
	if name == "" {
		return nil, &iamError{Code: iam.ErrCodeInvalidInputException, Error: errors.New("RoleName is required")}
	}
	if err := integration.ValidateRoleName(name); err != nil {
		return nil, &iamError{Code: iam.ErrCodeInvalidInputException, Error: err}
	}
	if path := values.Get("Path"); path != "" && path != "/" {
		return nil, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("role paths are not supported: %s", path)}
	}
	tags, iamErr := parseTagListParams(values)
	if iamErr != nil {
		return nil, iamErr
	}
	if len(tags) > MaxTagsPerRole {
		return nil, tooManyRoleTags(name)
	}
	// A config-file role is served beside the store, not from it, so the
	// store's create-if-absent cannot see it.
	existing, err := mgr.GetRole(ctx, name)
	if err == nil && existing != nil {
		return nil, &iamError{Code: iam.ErrCodeEntityAlreadyExistsException, Error: fmt.Errorf("role %s already exists", name)}
	}
	if err != nil && !errors.Is(err, integration.ErrRoleNotFound) {
		return nil, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
	trust, iamErr := parseTrustPolicy(values.Get("AssumeRolePolicyDocument"))
	if iamErr != nil {
		return nil, iamErr
	}
	role := &integration.RoleDefinition{
		RoleName:    name,
		TrustPolicy: trust,
		Tags:        tags,
		CreatedAt:   time.Now().UTC(),
		RoleId:      integration.NewRoleID(),
	}
	if iamErr := setRoleSettings(role, values); iamErr != nil {
		return nil, iamErr
	}
	// Validation first: only a bad request is InvalidInput. The write below
	// is created only if no role of this name exists by then, so of two
	// concurrent creates, one fails with EntityAlreadyExists.
	if err := integration.PrepareRoleDefinition(name, role); err != nil {
		return nil, &iamError{Code: iam.ErrCodeInvalidInputException, Error: err}
	}
	err = mgr.UpdateRole(ctx, name, func(current *integration.RoleDefinition) (*integration.RoleDefinition, error) {
		if current != nil {
			return nil, fmt.Errorf("%w: %s", integration.ErrRoleExists, name)
		}
		return role, nil
	})
	if iamErr := roleWriteError(err, nil); iamErr != nil {
		return nil, iamErr
	}
	resp := &iamlib.CreateRoleResponse{}
	resp.CreateRoleResult.Role = toIAMRole(role)
	return resp, nil
}

func (e *EmbeddedIamApi) getRole(ctx context.Context, mgr *integration.IAMManager, values url.Values) (*iamlib.GetRoleResponse, *iamError) {
	role, iamErr := requireRole(ctx, mgr, values)
	if iamErr != nil {
		return nil, iamErr
	}
	resp := &iamlib.GetRoleResponse{}
	resp.GetRoleResult.Role = toIAMRole(role)
	return resp, nil
}

func (e *EmbeddedIamApi) listRoles(ctx context.Context, mgr *integration.IAMManager, values url.Values) (*iamlib.ListRolesResponse, *iamError) {
	resp := &iamlib.ListRolesResponse{}
	if !iamlib.ListsRootPath(values.Get("PathPrefix")) {
		return resp, nil
	}
	roles, err := mgr.ListRoles(ctx)
	if err != nil {
		return nil, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
	resp.ListRolesResult.Roles = make([]*iamlib.IAMRole, 0, len(roles))
	for _, role := range roles {
		view := toIAMRole(role)
		view.Tags = nil
		resp.ListRolesResult.Roles = append(resp.ListRolesResult.Roles, &view)
	}
	return resp, nil
}

func (e *EmbeddedIamApi) deleteRole(ctx context.Context, mgr *integration.IAMManager, values url.Values) (*iamlib.DeleteRoleResponse, *iamError) {
	role, iamErr := requireMutableRole(ctx, mgr, values)
	if iamErr != nil {
		return nil, iamErr
	}
	// The delete is decided against the role as it is when deleted, in the
	// store's atomic update: a policy attached meanwhile on another server is
	// a DeleteConflict, as AWS reports a role that still has policies.
	var refused *iamError
	err := mgr.UpdateRole(ctx, role.RoleName, func(current *integration.RoleDefinition) (*integration.RoleDefinition, error) {
		if current == nil {
			refused = &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("role %s not found", role.RoleName)}
			return nil, errRoleUpdateRefused
		}
		if len(current.AttachedPolicies) > 0 {
			refused = &iamError{Code: iam.ErrCodeDeleteConflictException, Error: fmt.Errorf("role %s has attached policies; detach them first", role.RoleName)}
			return nil, errRoleUpdateRefused
		}
		if len(current.InlinePolicies) > 0 {
			refused = &iamError{Code: iam.ErrCodeDeleteConflictException, Error: fmt.Errorf("role %s has inline policies; delete them first", role.RoleName)}
			return nil, errRoleUpdateRefused
		}
		return nil, nil
	})
	if iamErr := roleWriteError(err, refused); iamErr != nil {
		return nil, iamErr
	}
	return &iamlib.DeleteRoleResponse{}, nil
}

func (e *EmbeddedIamApi) updateAssumeRolePolicy(ctx context.Context, mgr *integration.IAMManager, values url.Values) (*iamlib.UpdateAssumeRolePolicyResponse, *iamError) {
	role, iamErr := requireMutableRole(ctx, mgr, values)
	if iamErr != nil {
		return nil, iamErr
	}
	trust, iamErr := parseTrustPolicy(values.Get("PolicyDocument"))
	if iamErr != nil {
		return nil, iamErr
	}
	if iamErr := updateRole(ctx, mgr, role.RoleName, func(current *integration.RoleDefinition) *iamError {
		current.TrustPolicy = trust
		return nil
	}); iamErr != nil {
		return nil, iamErr
	}
	return &iamlib.UpdateAssumeRolePolicyResponse{}, nil
}

// updateRoleSettings changes the description and the longest session of a role. What
// the request does not have stays as it is.
func (e *EmbeddedIamApi) updateRoleSettings(ctx context.Context, mgr *integration.IAMManager, values url.Values) (*integration.RoleDefinition, *iamError) {
	role, iamErr := requireMutableRole(ctx, mgr, values)
	if iamErr != nil {
		return nil, iamErr
	}
	iamErr = updateRole(ctx, mgr, role.RoleName, func(current *integration.RoleDefinition) *iamError {
		role = current
		return setRoleSettings(current, values)
	})
	return role, iamErr
}

// updateRoleDescription changes the description of a role, and returns the role.
func (e *EmbeddedIamApi) updateRoleDescription(ctx context.Context, mgr *integration.IAMManager, values url.Values) (*iamlib.UpdateRoleDescriptionResponse, *iamError) {
	if !values.Has("Description") {
		return nil, &iamError{Code: iam.ErrCodeInvalidInputException, Error: errors.New("Description is required")}
	}
	role, iamErr := e.updateRoleSettings(ctx, mgr, url.Values{"RoleName": values["RoleName"], "Description": values["Description"]})
	if iamErr != nil {
		return nil, iamErr
	}
	resp := &iamlib.UpdateRoleDescriptionResponse{}
	resp.UpdateRoleDescriptionResult.Role = toIAMRole(role)
	return resp, nil
}

// rolePolicyName resolves PolicyArn to the name of an existing managed policy.
func (e *EmbeddedIamApi) rolePolicyName(ctx context.Context, values url.Values) (string, *iamError) {
	name, err := iamPolicyNameFromArn(values.Get("PolicyArn"))
	if err != nil {
		return "", &iamError{Code: iam.ErrCodeInvalidInputException, Error: err}
	}
	if e.credentialManager == nil {
		return "", &iamError{Code: iam.ErrCodeServiceFailureException, Error: errors.New("credential manager not configured")}
	}
	existing, err := e.credentialManager.GetPolicy(ctx, name)
	if err != nil {
		return "", &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
	if existing == nil {
		return "", &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("policy %s not found", name)}
	}
	return name, nil
}

func (e *EmbeddedIamApi) attachRolePolicy(ctx context.Context, mgr *integration.IAMManager, values url.Values) (*iamlib.AttachRolePolicyResponse, *iamError) {
	role, iamErr := requireMutableRole(ctx, mgr, values)
	if iamErr != nil {
		return nil, iamErr
	}
	name, iamErr := e.rolePolicyName(ctx, values)
	if iamErr != nil {
		return nil, iamErr
	}
	if slices.Contains(role.AttachedPolicies, name) {
		return &iamlib.AttachRolePolicyResponse{}, nil
	}
	if iamErr := updateRole(ctx, mgr, role.RoleName, func(current *integration.RoleDefinition) *iamError {
		if slices.Contains(current.AttachedPolicies, name) {
			return nil
		}
		if len(current.AttachedPolicies) >= integration.MaxManagedPoliciesPerRole {
			return &iamError{Code: iam.ErrCodeLimitExceededException,
				Error: fmt.Errorf("cannot attach more than %d managed policies to role %s", integration.MaxManagedPoliciesPerRole, current.RoleName)}
		}
		current.AttachedPolicies = append(current.AttachedPolicies, name)
		return nil
	}); iamErr != nil {
		return nil, iamErr
	}
	return &iamlib.AttachRolePolicyResponse{}, nil
}

func (e *EmbeddedIamApi) detachRolePolicy(ctx context.Context, mgr *integration.IAMManager, values url.Values) (*iamlib.DetachRolePolicyResponse, *iamError) {
	role, iamErr := requireMutableRole(ctx, mgr, values)
	if iamErr != nil {
		return nil, iamErr
	}
	name, err := iamPolicyNameFromArn(values.Get("PolicyArn"))
	if err != nil {
		return nil, &iamError{Code: iam.ErrCodeInvalidInputException, Error: err}
	}
	if iamErr := updateRole(ctx, mgr, role.RoleName, func(current *integration.RoleDefinition) *iamError {
		idx := slices.Index(current.AttachedPolicies, name)
		if idx < 0 {
			return &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("policy %s is not attached to role %s", name, current.RoleName)}
		}
		current.AttachedPolicies = slices.Delete(current.AttachedPolicies, idx, idx+1)
		return nil
	}); iamErr != nil {
		return nil, iamErr
	}
	return &iamlib.DetachRolePolicyResponse{}, nil
}

func (e *EmbeddedIamApi) listAttachedRolePolicies(ctx context.Context, mgr *integration.IAMManager, values url.Values) (*iamlib.ListAttachedRolePoliciesResponse, *iamError) {
	role, iamErr := requireRole(ctx, mgr, values)
	if iamErr != nil {
		return nil, iamErr
	}
	resp := &iamlib.ListAttachedRolePoliciesResponse{}
	if !iamlib.ListsRootPath(values.Get("PathPrefix")) {
		return resp, nil
	}
	resp.ListAttachedRolePoliciesResult.AttachedPolicies = make([]*iamlib.IAMAttachedPolicy, 0, len(role.AttachedPolicies))
	for _, name := range role.AttachedPolicies {
		resp.ListAttachedRolePoliciesResult.AttachedPolicies = append(resp.ListAttachedRolePoliciesResult.AttachedPolicies,
			&iamlib.IAMAttachedPolicy{PolicyName: name, PolicyArn: iamPolicyArn(name)})
	}
	return resp, nil
}

// listRolePolicies lists the names of a role's inline policies.
func (e *EmbeddedIamApi) listRolePolicies(ctx context.Context, mgr *integration.IAMManager, values url.Values) (*iamlib.ListRolePoliciesResponse, *iamError) {
	role, iamErr := requireRole(ctx, mgr, values)
	if iamErr != nil {
		return nil, iamErr
	}
	resp := &iamlib.ListRolePoliciesResponse{}
	resp.ListRolePoliciesResult.PolicyNames = slices.Sorted(maps.Keys(role.InlinePolicies))
	return resp, nil
}

var inlinePolicyNamePattern = regexp.MustCompile(`^[\w+=,.@-]{1,128}$`)

// putRolePolicy adds an inline policy to a role, or replaces the one of the name.
func (e *EmbeddedIamApi) putRolePolicy(ctx context.Context, mgr *integration.IAMManager, values url.Values) (*iamlib.PutRolePolicyResponse, *iamError) {
	role, iamErr := requireMutableRole(ctx, mgr, values)
	if iamErr != nil {
		return nil, iamErr
	}
	name := values.Get("PolicyName")
	if !inlinePolicyNamePattern.MatchString(name) {
		return nil, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("invalid PolicyName %q: must be 1-128 characters of letters, digits and +=,.@_-", name)}
	}
	document, iamErr := e.parseRolePolicy(values.Get("PolicyDocument"))
	if iamErr != nil {
		return nil, iamErr
	}
	if iamErr := updateRole(ctx, mgr, role.RoleName, func(current *integration.RoleDefinition) *iamError {
		if current.InlinePolicies == nil {
			current.InlinePolicies = make(map[string]*policy.PolicyDocument)
		}
		current.InlinePolicies[name] = document
		size := 0
		for _, inline := range current.InlinePolicies {
			characters, err := policyCharacters(inline)
			if err != nil {
				return &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
			}
			size += characters
		}
		if size > integration.MaxInlinePolicySizePerRole {
			return &iamError{Code: iam.ErrCodeLimitExceededException,
				Error: fmt.Errorf("the inline policies of role %s have %d characters, more than %d", current.RoleName, size, integration.MaxInlinePolicySizePerRole)}
		}
		return nil
	}); iamErr != nil {
		return nil, iamErr
	}
	return &iamlib.PutRolePolicyResponse{}, nil
}

// policyCharacters counts the characters of a policy without white space, as AWS
// does for its quotas. How it was written is not known any more, so a list of one
// counts as the value alone, and a character that JSON can escape as the character.
func policyCharacters(document *policy.PolicyDocument) (int, error) {
	text, err := json.Marshal(document)
	if err != nil {
		return 0, err
	}
	var written policy_engine.PolicyDocument
	if err := json.Unmarshal(text, &written); err != nil {
		return 0, err
	}
	if text, err = json.Marshal(written); err != nil {
		return 0, err
	}
	return utf8.RuneCountInString(htmlEscapes.Replace(string(text))), nil
}

// htmlEscapes are the escapes that json.Marshal writes for characters that need none.
var htmlEscapes = strings.NewReplacer(`\u0026`, "&", `\u003c`, "<", `\u003e`, ">")

// parseRolePolicy decodes and validates a PolicyDocument like that of a managed
// policy, which is evaluated for a role as this one is.
func (e *EmbeddedIamApi) parseRolePolicy(text string) (*policy.PolicyDocument, *iamError) {
	if strings.TrimSpace(text) == "" {
		return nil, &iamError{Code: iam.ErrCodeInvalidInputException, Error: errors.New("PolicyDocument is required")}
	}
	malformed := func(err error) *iamError {
		return &iamError{Code: iam.ErrCodeMalformedPolicyDocumentException, Error: err}
	}
	submitted, err := e.GetPolicyDocument(&text)
	if err != nil {
		return nil, malformed(err)
	}
	normalized, err := json.Marshal(submitted)
	if err != nil {
		return nil, malformed(err)
	}
	document := &policy.PolicyDocument{}
	if err := json.Unmarshal(normalized, document); err != nil {
		return nil, malformed(err)
	}
	if err := integration.ValidateInlinePolicy(document); err != nil {
		return nil, malformed(err)
	}
	return document, nil
}

// getRolePolicy returns an inline policy of a role.
func (e *EmbeddedIamApi) getRolePolicy(ctx context.Context, mgr *integration.IAMManager, values url.Values) (*iamlib.GetRolePolicyResponse, *iamError) {
	role, iamErr := requireRole(ctx, mgr, values)
	if iamErr != nil {
		return nil, iamErr
	}
	name := values.Get("PolicyName")
	document, found := role.InlinePolicies[name]
	if !found {
		return nil, noSuchRolePolicy(role.RoleName, name)
	}
	text, err := json.Marshal(document)
	if err != nil {
		return nil, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
	resp := &iamlib.GetRolePolicyResponse{}
	resp.GetRolePolicyResult.RoleName = role.RoleName
	resp.GetRolePolicyResult.PolicyName = name
	// AWS returns the document URL-encoded.
	resp.GetRolePolicyResult.PolicyDocument = url.PathEscape(iamlib.PolicyDocumentText(text))
	return resp, nil
}

// deleteRolePolicy removes an inline policy from a role.
func (e *EmbeddedIamApi) deleteRolePolicy(ctx context.Context, mgr *integration.IAMManager, values url.Values) (*iamlib.DeleteRolePolicyResponse, *iamError) {
	role, iamErr := requireMutableRole(ctx, mgr, values)
	if iamErr != nil {
		return nil, iamErr
	}
	name := values.Get("PolicyName")
	if iamErr := updateRole(ctx, mgr, role.RoleName, func(current *integration.RoleDefinition) *iamError {
		if _, found := current.InlinePolicies[name]; !found {
			return noSuchRolePolicy(current.RoleName, name)
		}
		delete(current.InlinePolicies, name)
		return nil
	}); iamErr != nil {
		return nil, iamErr
	}
	return &iamlib.DeleteRolePolicyResponse{}, nil
}

func noSuchRolePolicy(roleName, policyName string) *iamError {
	return &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("the role policy with name %s cannot be found on role %s", policyName, roleName)}
}

// tagRole adds tags to a role. A tag with the key of an older one replaces it.
func (e *EmbeddedIamApi) tagRole(ctx context.Context, mgr *integration.IAMManager, values url.Values) (*iamlib.TagRoleResponse, *iamError) {
	role, iamErr := requireMutableRole(ctx, mgr, values)
	if iamErr != nil {
		return nil, iamErr
	}
	tags, iamErr := parseTagListParams(values)
	if iamErr != nil {
		return nil, iamErr
	}
	if len(tags) == 0 {
		return nil, &iamError{Code: iam.ErrCodeInvalidInputException, Error: errors.New("at least one tag is required")}
	}
	if iamErr := updateRole(ctx, mgr, role.RoleName, func(current *integration.RoleDefinition) *iamError {
		current.Tags = mergeUserTags(current.Tags, tags)
		if len(current.Tags) > MaxTagsPerRole {
			return tooManyRoleTags(current.RoleName)
		}
		return nil
	}); iamErr != nil {
		return nil, iamErr
	}
	return &iamlib.TagRoleResponse{}, nil
}

// untagRole removes the tags with the given keys from a role. A key that the role
// does not have is no error.
func (e *EmbeddedIamApi) untagRole(ctx context.Context, mgr *integration.IAMManager, values url.Values) (*iamlib.UntagRoleResponse, *iamError) {
	role, iamErr := requireMutableRole(ctx, mgr, values)
	if iamErr != nil {
		return nil, iamErr
	}
	keys, iamErr := parseTagKeysParams(values)
	if iamErr != nil {
		return nil, iamErr
	}
	if len(keys) == 0 {
		return nil, &iamError{Code: iam.ErrCodeInvalidInputException, Error: errors.New("at least one TagKeys entry is required")}
	}
	if iamErr := updateRole(ctx, mgr, role.RoleName, func(current *integration.RoleDefinition) *iamError {
		current.Tags = slices.DeleteFunc(current.Tags, func(tag *iam_pb.UserTag) bool { return slices.Contains(keys, tag.Key) })
		return nil
	}); iamErr != nil {
		return nil, iamErr
	}
	return &iamlib.UntagRoleResponse{}, nil
}

// listRoleTags lists the tags of a role. All of them fit in one answer.
func (e *EmbeddedIamApi) listRoleTags(ctx context.Context, mgr *integration.IAMManager, values url.Values) (*iamlib.ListRoleTagsResponse, *iamError) {
	role, iamErr := requireRole(ctx, mgr, values)
	if iamErr != nil {
		return nil, iamErr
	}
	resp := &iamlib.ListRoleTagsResponse{}
	resp.ListRoleTagsResult.Tags = sortedTags(role.Tags)
	return resp, nil
}

func tooManyRoleTags(roleName string) *iamError {
	return &iamError{Code: iam.ErrCodeLimitExceededException, Error: fmt.Errorf("role %s cannot have more than %d tags", roleName, MaxTagsPerRole)}
}

// listInstanceProfilesForRole lists the instance profiles that hold a role.
// There are none, but tools ask before they delete a role.
func (e *EmbeddedIamApi) listInstanceProfilesForRole(ctx context.Context, mgr *integration.IAMManager, values url.Values) (*iamlib.ListInstanceProfilesForRoleResponse, *iamError) {
	if _, iamErr := requireRole(ctx, mgr, values); iamErr != nil {
		return nil, iamErr
	}
	return &iamlib.ListInstanceProfilesForRoleResponse{}, nil
}
