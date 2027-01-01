package s3tables

import (
	"context"
	"fmt"
	"net/http"
	"path"
	"reflect"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// IAMAuthorizer allows s3tables handlers to evaluate IAM policies without importing s3api.
type IAMAuthorizer interface {
	IsActionAllowed(ctx context.Context, request *integration.ActionRequest) (bool, error)
}

// SetIAMAuthorizer injects the IAM authorizer for policy-based access checks.
func (h *S3TablesHandler) SetIAMAuthorizer(authorizer IAMAuthorizer) {
	h.iamAuthorizer = authorizer
}

// IAMPolicyEvaluator judges an action on a resource under the IAM policies
// attached to the caller of r and to its groups.
type IAMPolicyEvaluator interface {
	EvaluateIAMPolicy(r *http.Request, action, resource string, policyContext *PolicyContext) (allowed, denied bool)
}

// SetIAMPolicyEvaluator injects the evaluator of the caller's attached IAM policies.
func (h *S3TablesHandler) SetIAMPolicyEvaluator(evaluator IAMPolicyEvaluator) {
	h.iamPolicy = evaluator
}

// identityPolicyFor binds the attached IAM policy evaluator to the caller of r,
// or is nil when there is no evaluator or no authenticated identity.
func (h *S3TablesHandler) identityPolicyFor(r *http.Request) func(action, resource string, ctx *PolicyContext) (bool, bool) {
	if h.iamPolicy == nil || r == nil || s3_constants.GetIdentityFromContext(r) == nil {
		return nil
	}
	return func(action, resource string, ctx *PolicyContext) (bool, bool) {
		return h.iamPolicy.EvaluateIAMPolicy(r, action, resource, ctx)
	}
}

// ObjectReader answers for the S3 grants of a caller.
type ObjectReader interface {
	// MayReadObject reports whether the caller of r may get the object over S3.
	MayReadObject(r *http.Request, bucket, object string) bool
}

type objectReaderKey struct{}

// WithObjectReader lets the operations run for r, an authenticated request, ask
// gateway what its caller may read. The grants are judged on r itself, as the
// request a Manager builds carries only a part of it.
func WithObjectReader(r *http.Request, gateway any) *http.Request {
	reader, ok := gateway.(ObjectReader)
	if !ok {
		return r
	}
	return r.WithContext(context.WithValue(r.Context(), objectReaderKey{}, func(bucket, object string) bool {
		return reader.MayReadObject(r, bucket, object)
	}))
}

// refuseUnreadableFiles answers a request whose record would take over the files
// under root, unless its caller may read them over S3: whoever may load the
// table gets them, and a permission to create tables says nothing about files
// that are there already. A key that no policy can name stands for everything
// under root, so a grant on some of the files is not enough.
func (h *S3TablesHandler) refuseUnreadableFiles(w http.ResponseWriter, r *http.Request, bucketName, root, metadataLocation string) error {
	mayRead, ok := r.Context().Value(objectReaderKey{}).(func(bucket, object string) bool)
	if h.trusted || !ok && h.defaultAllow {
		return nil
	}
	objects := []string{path.Join(root, generateVersionToken())}
	if file := warehouseDir(metadataLocation); file != "" && file != root {
		objects = append(objects, file)
	}
	for _, object := range objects {
		if !ok || !mayRead(bucketName, strings.TrimPrefix(object, GetTableBucketPath(bucketName)+"/")) {
			h.writeError(w, http.StatusForbidden, ErrCodeAccessDenied, "not authorized to read the files at this location")
			return ErrAccessDenied
		}
	}
	return nil
}

// readsBucketTags reports whether checking r may read the table bucket's tags:
// its policy or the caller's attached policies can be conditioned on them.
func (h *S3TablesHandler) readsBucketTags(r *http.Request, bucketPolicy string) bool {
	return bucketPolicy != "" || h.identityPolicyFor(r) != nil
}

func (h *S3TablesHandler) shouldUseIAM(r *http.Request, identityActions, identityPolicyNames []string) bool {
	if h.iamAuthorizer == nil || r == nil {
		return false
	}
	if s3_constants.GetIdentityFromContext(r) == nil {
		return false
	}
	// When default-allow is enabled, keep anonymous requests on the legacy path
	// to preserve zero-config behavior (IAM policies are not available for anonymous).
	if h.defaultAllow && isAnonymousIdentity(r) {
		return false
	}
	// An empty inline `identityActions` slice doesn't mean the identity has no
	// permissions—it just means authorization lives in IAM policies or session
	// tokens instead of static action lists. We therefore prefer the IAM path
	// whenever inline actions are absent and fall back to default policy names
	// or session tokens.
	if hasSessionToken(r) {
		return true
	}
	if len(identityActions) == 0 {
		return true
	}
	return len(identityPolicyNames) > 0
}

// iamGrant reports whether the caller's IAM policies allow action on resource,
// whose tags and bucket tags ctx carries for aws:ResourceTag and
// s3tables:TableBucketTag conditions.
type iamGrant func(action, resource string, ctx *PolicyContext) bool

// iamGrantFor is the caller's IAM grant, or nil for a caller shouldUseIAM keeps
// on inline actions.
func (h *S3TablesHandler) iamGrantFor(r *http.Request) iamGrant {
	policyNames := getIdentityPolicyNames(r)
	if !h.shouldUseIAM(r, getIdentityActions(r), policyNames) {
		return nil
	}
	return func(action, resource string, ctx *PolicyContext) bool {
		if !withinActionBoundary(action, ctx) {
			return false
		}
		allowed, err := h.authorizeIAMAction(r, policyNames, action, nil, ctx, resource)
		return err == nil && allowed
	}
}

// defaultAllowFor reports whether the open-by-default fallback applies: only for
// trusted tooling or when no principal was resolved at all. A resolved identity
// — the configured anonymous identity included — is scoped by its grant and
// must pass an explicit check.
func (h *S3TablesHandler) defaultAllowFor(r *http.Request) bool {
	if h.trusted {
		return true
	}
	if !h.defaultAllow {
		return false
	}
	// The Manager path forwards only the identity name, so a name alone (no
	// identity object) still counts as an authenticated principal.
	return s3_constants.GetIdentityFromContext(r) == nil && s3_constants.GetIdentityNameFromContext(r) == ""
}

// actionBoundaryFor returns the actions a restricted service account key is
// limited to, or nil when no limit applies: any other identity, and trusted
// tooling acting after its caller was authorized.
func (h *S3TablesHandler) actionBoundaryFor(r *http.Request) []string {
	if h.trusted {
		return nil
	}
	return identityActionList(r, "permissionBoundary")
}

func isAnonymousIdentity(r *http.Request) bool {
	val, ok := getIdentityStructValue(r)
	if !ok {
		return false
	}
	if nameField := val.FieldByName("Name"); nameField.IsValid() && nameField.Kind() == reflect.String {
		if nameField.String() == s3_constants.AccountAnonymousId {
			return true
		}
	}
	accountField := val.FieldByName("Account")
	if accountField.IsValid() && !accountField.IsNil() {
		if accountField.Kind() == reflect.Ptr {
			accountField = accountField.Elem()
		}
		if accountField.Kind() == reflect.Struct {
			if idField := accountField.FieldByName("Id"); idField.IsValid() && idField.Kind() == reflect.String {
				if idField.String() == s3_constants.AccountAnonymousId {
					return true
				}
			}
		}
	}
	return false
}

func hasSessionToken(r *http.Request) bool {
	return extractSessionToken(r) != ""
}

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
	return r.URL.Query().Get("X-Amz-Security-Token")
}

// authorizeIAMAction judges action on resources under the caller's IAM
// policies; resourceCtx, when set, carries the tags aws:ResourceTag and
// s3tables:TableBucketTag conditions read, and the requested encryption.
func (h *S3TablesHandler) authorizeIAMAction(r *http.Request, identityPolicyNames []string, action string, requestTags map[string]string, resourceCtx *PolicyContext, resources ...string) (bool, error) {
	if h.iamAuthorizer == nil {
		err := fmt.Errorf("nil iamAuthorizer in authorizeIAMAction")
		glog.V(2).Infof("S3Tables: %v", err)
		return false, err
	}
	principal := callerPrincipalArn(r)
	if principal == "" {
		return false, fmt.Errorf("missing principal for IAM authorization")
	}

	if !strings.Contains(action, ":") {
		action = "s3tables:" + action
	}

	sessionToken := extractSessionToken(r)

	requestContext := buildIAMRequestContext(r, getIdentityClaims(r), requestTags)
	if resourceCtx != nil {
		if requestContext == nil {
			requestContext = make(map[string]interface{})
		}
		for key, value := range resourceCtx.ResourceTags {
			requestContext["aws:ResourceTag/"+key] = value
		}
		for key, value := range resourceCtx.TableBucketTags {
			requestContext["s3tables:TableBucketTag/"+key] = value
		}
		if resourceCtx.SSEAlgorithm != "" {
			requestContext["s3tables:SSEAlgorithm"] = resourceCtx.SSEAlgorithm
		}
	}
	policyNames := identityPolicyNames
	if len(policyNames) == 0 {
		policyNames = getIdentityPolicyNames(r)
	}

	if len(resources) == 0 {
		return false, fmt.Errorf("no resources provided to authorizeIAMAction")
	}
	checkedResource := false
	for _, resource := range resources {
		if resource == "" {
			continue
		}
		checkedResource = true
		allowed, err := h.iamAuthorizer.IsActionAllowed(r.Context(), &integration.ActionRequest{
			Principal:      principal,
			Action:         action,
			Resource:       resource,
			SessionToken:   sessionToken,
			RequestContext: requestContext,
			PolicyNames:    policyNames,
		})
		if err != nil {
			glog.V(2).Infof("S3Tables: IAM authorization error action=%s resource=%s principal=%s: %v", action, resource, principal, err)
			return false, err
		}
		if !allowed {
			err := fmt.Errorf("access denied by IAM for resource %s", resource)
			return false, err
		}
	}
	if !checkedResource {
		return false, fmt.Errorf("no non-empty resources provided to authorizeIAMAction")
	}
	return true, nil
}

func getIdentityPrincipalArn(r *http.Request) string {
	val, ok := getIdentityStructValue(r)
	if !ok {
		return ""
	}
	field := val.FieldByName("PrincipalArn")
	if field.IsValid() && field.Kind() == reflect.String {
		return field.String()
	}
	return ""
}

// callerPrincipalArn returns the ARN the server knows the caller by.
func callerPrincipalArn(r *http.Request) string {
	if principal := r.Header.Get(s3_constants.SeaweedFSPrincipalHeader); principal != "" {
		return principal
	}
	return getIdentityPrincipalArn(r)
}

// callerArns returns the ARNs by which a policy can name the caller: its own, and for a
// session those of the role or the user whose session it is.
func callerArns(r *http.Request) []string {
	var arns []string
	if arn := callerPrincipalArn(r); arn != "" {
		arns = append(arns, arn)
	}
	owners, _ := getIdentityClaims(r)[s3_constants.SessionOwnersClaim].([]string)
	return append(arns, owners...)
}

func getIdentityPolicyNames(r *http.Request) []string {
	val, ok := getIdentityStructValue(r)
	if !ok {
		return nil
	}
	field := val.FieldByName("PolicyNames")
	if !field.IsValid() || field.Kind() != reflect.Slice {
		return nil
	}
	policies := make([]string, 0, field.Len())
	for i := 0; i < field.Len(); i++ {
		item := field.Index(i)
		if item.Kind() == reflect.String {
			policies = append(policies, item.String())
		} else if item.CanInterface() {
			policies = append(policies, fmt.Sprint(item.Interface()))
		}
	}
	if len(policies) == 0 {
		return nil
	}
	return policies
}

func getIdentityClaims(r *http.Request) map[string]interface{} {
	val, ok := getIdentityStructValue(r)
	if !ok {
		return nil
	}
	field := val.FieldByName("Claims")
	if !field.IsValid() || field.Kind() != reflect.Map || field.IsNil() {
		return nil
	}
	if field.Type().Key().Kind() != reflect.String {
		return nil
	}
	claims := make(map[string]interface{}, field.Len())
	for _, key := range field.MapKeys() {
		if key.Kind() != reflect.String {
			continue
		}
		val := field.MapIndex(key)
		if !val.IsValid() {
			continue
		}
		claims[key.String()] = val.Interface()
	}
	if len(claims) == 0 {
		return nil
	}
	return claims
}

func buildIAMRequestContext(r *http.Request, claims map[string]interface{}, requestTags map[string]string) map[string]interface{} {
	ctx := make(map[string]interface{})
	for key, value := range requestTags {
		ctx["aws:RequestTag/"+key] = value
	}
	if keys := mapKeys(requestTags); len(keys) > 0 {
		ctx["aws:TagKeys"] = keys
	}
	if ua := r.Header.Get("User-Agent"); ua != "" {
		ctx["userAgent"] = ua
	}
	if referer := r.Header.Get("Referer"); referer != "" {
		ctx["referer"] = referer
	}
	policy_engine.AddIdentityClaims(ctx, claims)
	if len(ctx) == 0 {
		return nil
	}
	return ctx
}

// getIdentityStructValue fetches the identity struct held in the request context.
// The identity is expected to be a pointer to a struct with the fields used by
// the reflection helpers (PrincipalArn string, PolicyNames []string,
// Claims map[string]interface{}).
// This helper centralizes the nil-check and ptr-deref logic so callers focus on
// reading the specific fields they need.
func getIdentityStructValue(r *http.Request) (reflect.Value, bool) {
	identityRaw := s3_constants.GetIdentityFromContext(r)
	if identityRaw == nil {
		return reflect.Value{}, false
	}
	val := reflect.ValueOf(identityRaw)
	if val.Kind() == reflect.Ptr {
		val = val.Elem()
	}
	if val.Kind() != reflect.Struct {
		return reflect.Value{}, false
	}
	return val, true
}
