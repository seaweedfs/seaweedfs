package s3tables

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

const (
	TablesPath       = s3_constants.DefaultBucketsPath
	DefaultAccountID = "000000000000"
	DefaultRegion    = "us-east-1"
	// StagedTablesDirName holds the Iceberg stage-create markers of a bucket, and
	// those of the locations that a drop is cleaning up.
	StagedTablesDirName = ".iceberg_staged"

	// Extended entry attributes for metadata storage
	ExtendedKeyTableBucket     = s3_constants.ExtS3TablesPrefix + "tableBucket"
	ExtendedKeyMetadata        = s3_constants.ExtS3TablesPrefix + "metadata"
	ExtendedKeyMetadataVersion = s3_constants.ExtS3TablesPrefix + "metadataVersion"
	ExtendedKeyPolicy          = s3_constants.ExtS3TablesPrefix + "policy"
	ExtendedKeyTags            = s3_constants.ExtS3TablesPrefix + "tags"
	ExtendedKeyMaintenance     = s3_constants.ExtS3TablesPrefix + "maintenance"
	// Written by the maintenance worker, read by GetTableMaintenanceJobStatus.
	// Separate from ExtendedKeyMaintenance so worker and operator writes do not
	// contend on the same attribute.
	ExtendedKeyMaintenanceStatus = s3_constants.ExtS3TablesPrefix + "maintenanceStatus"
	ExtendedKeyEntryType         = s3_constants.ExtS3TablesPrefix + "entryType"
	// ExtendedKeyDeleting marks a catalog record claimed by an in-flight
	// create, delete or rename, so the claim survives until the operation
	// finishes or releases it. A table carries "create", "rename" or "delete"
	// with a token; a namespace being deleted carries the random claim token
	// written by claimForDelete.
	ExtendedKeyDeleting = s3_constants.ExtS3TablesPrefix + "deleting"
	// ExtendedKeyMoving holds the metadata an update moving a record's root is
	// about to write, so the record holds both roots until the move lands.
	ExtendedKeyMoving = s3_constants.ExtS3TablesPrefix + "moving"
	// ExtendedKeyTopicDetached marks a table an MQ topic left while it held no
	// snapshot; the topic's copier refuses to publish onto a table carrying it.
	ExtendedKeyTopicDetached = s3_constants.ExtS3TablesPrefix + "topicDetached"
	// ExtendedKeyCompactionKeyRanges is what the compaction of a spatial table
	// remembers between its runs. It goes with the record, and one left without
	// a record means nothing.
	ExtendedKeyCompactionKeyRanges = s3_constants.ExtS3TablesPrefix + "compactionKeyRanges"

	// ExtendedKeyVectorPolicy is written by the S3 Vectors service on table
	// buckets. It lives here rather than in the vectors package so the catalog
	// can assert it in its update preconditions: a whole-entry write that does
	// not know the key could silently erase a concurrently saved vector policy.
	ExtendedKeyVectorPolicy = "s3vectors-policy"

	// Entry-type marker values for ExtendedKeyEntryType. Absent or "table" means
	// a table; views are stored like tables but tagged "view".
	EntryTypeTable = "table"
	EntryTypeView  = "view"

	// MaxRequestBodySize is the largest request body the handler reads (10MB).
	// In-process callers that send a table's full metadata check against it.
	MaxRequestBodySize = 10 * 1024 * 1024
)

var (
	ErrVersionTokenMismatch = errors.New("version token mismatch")
	ErrAccessDenied         = errors.New("access denied")
	ErrTableAlreadyExists   = errors.New("table already exists")
)

type ResourceType string

const (
	ResourceTypeBucket ResourceType = "bucket"
	ResourceTypeTable  ResourceType = "table"
)

// S3TablesHandler handles S3 Tables API requests
type S3TablesHandler struct {
	region            string
	accountID         string
	defaultAllow      bool // Whether to allow access by default (for zero-config IAM)
	trusted           bool // Trusted local tooling (shell/admin) bypasses authorization
	iamAuthorizer     IAMAuthorizer
	requestConditions func(*http.Request) map[string]interface{}
	iamPolicy         IAMPolicyEvaluator
	localAccountIDs   func(string) bool
	sharedPrincipal   func(principal, name string) bool
	oidcIssuers       func(context.Context) []string
	canEncrypt        func() bool
	bucketDeleted     func(bucketName string)
	readMetadata      func(ctx context.Context, bucketName, metadataLocation string) ([]byte, error)
}

// NewS3TablesHandler creates a new S3 Tables handler
func NewS3TablesHandler() *S3TablesHandler {
	return &S3TablesHandler{
		region:       DefaultRegion,
		accountID:    DefaultAccountID,
		defaultAllow: false,
	}
}

// SetRegion sets the AWS region for ARN generation
func (h *S3TablesHandler) SetRegion(region string) {
	if region != "" {
		h.region = region
	}
}

// SetAccountID sets the AWS account ID for ARN generation
func (h *S3TablesHandler) SetAccountID(accountID string) {
	if accountID != "" {
		h.accountID = accountID
	}
}

// SetDefaultAllow sets whether to allow access by default
func (h *S3TablesHandler) SetDefaultAllow(allow bool) {
	h.defaultAllow = allow
}

// SetTrusted lets local tooling that talks to the filer directly (shell, admin
// console) bypass authorization. HTTP-facing callers must not set it.
func (h *S3TablesHandler) SetTrusted(trusted bool) {
	h.trusted = trusted
}

// SetLocalAccountChecker injects the predicate that recognizes account IDs of
// configured local identities, so a stored owner that names one is never
// re-anchored to an OIDC subject.
func (h *S3TablesHandler) SetLocalAccountChecker(fn func(string) bool) {
	h.localAccountIDs = fn
}

// SharedPrincipalChecker reports whether principal, as IdentityPrincipal gives
// it, also stands for a configured identity other than name.
type SharedPrincipalChecker interface {
	SharesCatalogPrincipal(principal, name string) bool
}

// SetSharedPrincipalChecker injects the SharedPrincipalChecker predicate, which
// decides who owns a table bucket that records no creator.
func (h *S3TablesHandler) SetSharedPrincipalChecker(fn func(principal, name string) bool) {
	h.sharedPrincipal = fn
}

// SetTrustedIssuerSource injects the configured OIDC issuer set. A federated
// STS session carries no asserted issuers, so its legacy owner checks read it.
func (h *S3TablesHandler) SetTrustedIssuerSource(fn func(context.Context) []string) {
	h.oidcIssuers = fn
}

// SetEncryptionChecker injects the predicate that tells whether the gateway
// holds an SSE-S3 key, so a bucket whose declared AES256 the write path
// applies is not created where every write would then fail.
func (h *S3TablesHandler) SetEncryptionChecker(fn func() bool) {
	h.canEncrypt = fn
}

// SetBucketDeleted injects what the gateway does after a table bucket is deleted.
func (h *S3TablesHandler) SetBucketDeleted(fn func(bucketName string)) {
	h.bucketDeleted = fn
}

// BucketActionPruner is a gateway whose users can have actions for a bucket.
type BucketActionPruner interface {
	// PruneBucketActions takes the actions for a deleted bucket from the users,
	// who would have them for a new bucket of that name.
	PruneBucketActions(bucketName string)
}

// SetMetadataReader injects the reader of a metadata file in a table bucket,
// which UpdateTableMetadataLocation checks before taking it.
func (h *S3TablesHandler) SetMetadataReader(fn func(ctx context.Context, bucketName, metadataLocation string) ([]byte, error)) {
	h.readMetadata = fn
}

// FilerClient interface for filer operations
type FilerClient interface {
	WithFilerClient(streamingMode bool, fn func(client filer_pb.SeaweedFilerClient) error) error
}

// HandleRequest is the main entry point for S3 Tables API requests
func (h *S3TablesHandler) HandleRequest(w http.ResponseWriter, r *http.Request, filerClient FilerClient) {
	r = r.WithContext(s3_constants.WithOneIdentity(r.Context()))
	operation := r.Header.Get("X-Amz-Target")
	if operation != "" {
		if idx := strings.LastIndex(operation, "."); idx != -1 {
			operation = operation[idx+1:]
		}
	}
	if operation == "" {
		glog.V(1).Infof("S3Tables: missing X-Amz-Target header")
		h.writeError(w, http.StatusBadRequest, ErrCodeInvalidRequest, "Missing X-Amz-Target header")
		return
	}

	glog.V(3).Infof("S3Tables: handling operation %s", operation)

	// the status the handler answers decides how its error is logged (logRequestError)
	sw := &statusRecorder{ResponseWriter: w}
	w = sw
	fence := h.fenceVectorNamespace(w, r, filerClient, operation)
	if fence != nil {
		w, filerClient = fence, fence
	}

	var err error
	switch operation {
	// Table Bucket operations
	case "CreateTableBucket":
		err = h.handleCreateTableBucket(w, r, filerClient)
	case "GetTableBucket":
		err = h.handleGetTableBucket(w, r, filerClient)
	case "ListTableBuckets":
		err = h.handleListTableBuckets(w, r, filerClient)
	case "DeleteTableBucket":
		err = h.handleDeleteTableBucket(w, r, filerClient)

	// Table Bucket Policy operations
	case "PutTableBucketPolicy":
		err = h.handlePutTableBucketPolicy(w, r, filerClient)
	case "GetTableBucketPolicy":
		err = h.handleGetTableBucketPolicy(w, r, filerClient)
	case "DeleteTableBucketPolicy":
		err = h.handleDeleteTableBucketPolicy(w, r, filerClient)

	// Namespace operations
	case "CreateNamespace":
		err = h.handleCreateNamespace(w, r, filerClient)
	case "GetNamespace":
		err = h.handleGetNamespace(w, r, filerClient)
	case "UpdateNamespace":
		err = h.handleUpdateNamespace(w, r, filerClient)
	case "ListNamespaces":
		err = h.handleListNamespaces(w, r, filerClient)
	case "DeleteNamespace":
		err = h.handleDeleteNamespace(w, r, filerClient)

	// Table operations
	case "CreateTable":
		err = h.handleCreateTable(w, r, filerClient)
	case "RegisterTable":
		err = h.handleRegisterTable(w, r, filerClient)
	case "GetTable":
		err = h.handleGetTable(w, r, filerClient)
	case "GetTableMetadataLocation":
		err = h.handleGetTableMetadataLocation(w, r, filerClient)
	case "ListTables":
		err = h.handleListTables(w, r, filerClient)
	case "UpdateTable", "UpdateTableMetadataLocation":
		err = h.handleUpdateTable(w, r, filerClient, operation)
	case "DeleteTable":
		err = h.handleDeleteTable(w, r, filerClient)
	case "RenameTable":
		err = h.handleRenameTable(w, r, filerClient)

	// View operations
	case "CreateView":
		err = h.handleCreateView(w, r, filerClient)
	case "GetView":
		err = h.handleGetView(w, r, filerClient)
	case "ListViews":
		err = h.handleListViews(w, r, filerClient)
	case "UpdateView":
		err = h.handleUpdateView(w, r, filerClient)
	case "DeleteView":
		err = h.handleDeleteView(w, r, filerClient)
	case "RenameView":
		err = h.handleRenameView(w, r, filerClient)

	// Table Policy operations
	case "PutTablePolicy":
		err = h.handlePutTablePolicy(w, r, filerClient)
	case "GetTablePolicy":
		err = h.handleGetTablePolicy(w, r, filerClient)
	case "DeleteTablePolicy":
		err = h.handleDeleteTablePolicy(w, r, filerClient)

	// Maintenance configuration operations
	case "PutTableBucketMaintenanceConfiguration":
		err = h.handlePutTableBucketMaintenanceConfiguration(w, r, filerClient)
	case "GetTableBucketMaintenanceConfiguration":
		err = h.handleGetTableBucketMaintenanceConfiguration(w, r, filerClient)
	case "PutTableMaintenanceConfiguration":
		err = h.handlePutTableMaintenanceConfiguration(w, r, filerClient)
	case "GetTableMaintenanceConfiguration":
		err = h.handleGetTableMaintenanceConfiguration(w, r, filerClient)
	case "GetTableMaintenanceJobStatus":
		err = h.handleGetTableMaintenanceJobStatus(w, r, filerClient)

	// Tagging operations
	case "TagResource":
		err = h.handleTagResource(w, r, filerClient)
	case "ListTagsForResource":
		err = h.handleListTagsForResource(w, r, filerClient)
	case "UntagResource":
		err = h.handleUntagResource(w, r, filerClient)

	default:
		h.writeError(w, http.StatusBadRequest, ErrCodeInvalidRequest, fmt.Sprintf("Unknown operation: %s", operation))
		return
	}

	if fence != nil {
		fence.settle()
	}
	if err != nil {
		logRequestError(operation, sw.status, err)
	}
}

// A refusal the handler answered with a 4xx (access denied, not authorized,
// not found, already exists, not empty) is the API working as intended, not a
// server fault; it is logged at V(1). A 5xx, or an error returned without any
// status written, stays at ERROR.
var (
	logClientRefusal = func(format string, args ...interface{}) { glog.V(1).Infof(format, args...) }
	logServerError   = glog.Errorf
)

func logRequestError(operation string, status int, err error) {
	if status >= 400 && status < 500 {
		logClientRefusal("S3Tables: %s refused (%d): %v", operation, status, err)
		return
	}
	logServerError("S3Tables: error handling %s: %v", operation, err)
}

// statusRecorder remembers the first status written through it.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (s *statusRecorder) WriteHeader(code int) {
	if s.status == 0 {
		s.status = code
	}
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusRecorder) Write(b []byte) (int, error) {
	if s.status == 0 {
		s.status = http.StatusOK
	}
	return s.ResponseWriter.Write(b)
}

// Unwrap lets http.NewResponseController reach the underlying writer, so it
// flushes (or reports ErrNotSupported) exactly as that writer does.
func (s *statusRecorder) Unwrap() http.ResponseWriter { return s.ResponseWriter }

// Principal/authorization helpers

// getAccountID returns a stable caller identifier for ownership and permission checks.
// Reflection depends on the identity shape produced by JWT/STS auth (Account *struct{Id string},
// Claims map[string]interface{} containing string values for preferred_username/sub, and optional
// identity name/header values). Changing those fields without updating the reflection here will
// break the handler, so refactorers should replace this with a typed interface if needed.
func (h *S3TablesHandler) getAccountID(r *http.Request) string {
	identityRaw := s3_constants.GetIdentityFromContext(r)
	if identityRaw != nil {
		// Use reflection to access identity fields and avoid import cycles.
		val := reflect.ValueOf(identityRaw)
		if val.Kind() == reflect.Ptr {
			val = val.Elem()
		}
		if val.Kind() == reflect.Struct {
			// Prefer stable claims from JWT/STS identities. Only "sub" is guaranteed durable per OIDC;
			// preferred_username is ergonomic but can rotate and may orphan ownership data, while email
			// is explicitly excluded to avoid storing PII in metadata.
			if principal := claimsPrincipal(identityClaimsMap(val)); principal != "" {
				return principal
			}

			accountField := val.FieldByName("Account")
			if accountField.IsValid() && !accountField.IsNil() {
				accountVal := accountField.Elem()
				if accountVal.Kind() == reflect.Struct {
					idField := accountVal.FieldByName("Id")
					if idField.IsValid() && idField.Kind() == reflect.String {
						if principal := accountPrincipal(idField.String(), getIdentityActions(r)); principal != "" {
							return principal
						}
					}
				}
			}
		}
	}

	if identityName := s3_constants.GetIdentityNameFromContext(r); identityName != "" {
		if principal := normalizePrincipalID(identityName); principal != "" {
			return principal
		}
	}

	if principal := accountPrincipal(r.Header.Get(s3_constants.AmzAccountId), getIdentityActions(r)); principal != "" {
		return principal
	}
	return h.accountID
}

// claimsPrincipal returns the principal the claims of a JWT/STS identity name.
func claimsPrincipal(claims map[string]interface{}) string {
	// aws:userid is the issuer-namespaced (sub, iss) hash; a bare
	// sub or preferred_username collides across providers.
	for _, claimKey := range []string{"aws:userid", "sub", "preferred_username"} {
		if principal := normalizePrincipalID(claimString(claims, claimKey)); principal != "" {
			return principal
		}
	}
	return ""
}

// accountPrincipal returns the principal an identity gets from its account, if any.
func accountPrincipal[A ~string](accountID string, actions []A) string {
	principal := normalizePrincipalID(accountID)
	// Account-less identities default to the admin account; only
	// keep it for real admins, else use the unique identity name.
	if principal == s3_constants.AccountAdminId && !hasAdminAction(actions) {
		return ""
	}
	return principal
}

// IdentityPrincipal returns the principal of a configured identity: its
// account, which other identities can share, or else its name.
func IdentityPrincipal[A ~string](name, accountID string, actions []A) string {
	if principal := accountPrincipal(accountID, actions); principal != "" {
		return principal
	}
	return normalizePrincipalID(name)
}

// creatorIdentity is the OwnerIdentity of a table bucket the caller creates,
// empty when the caller's principal stands for no one else.
func creatorIdentity(r *http.Request) string {
	val, ok := getIdentityStructValue(r)
	if !ok || claimsPrincipal(identityClaimsMap(val)) != "" {
		return ""
	}
	if nameField := val.FieldByName("Name"); nameField.IsValid() && nameField.Kind() == reflect.String {
		return nameField.String()
	}
	return ""
}

// ownerCheck returns whether the caller of r, whose principal is the owner
// account of a table bucket, is the identity the bucket belongs to. A record
// without one belongs to the account's only identity, or to none of several.
func (h *S3TablesHandler) ownerCheck(r *http.Request, ownerIdentity string) func(principal string) bool {
	if _, ok := getIdentityStructValue(r); !ok || h.trusted {
		return nil
	}
	return func(principal string) bool {
		name := creatorIdentity(r)
		if ownerIdentity != "" {
			return name == ownerIdentity
		}
		return name == "" || h.sharedPrincipal == nil || !h.sharedPrincipal(principal, name)
	}
}

// identityClaimsMap extracts the Claims map from an identity value, using
// reflection to avoid an import cycle with the s3api identity type.
func identityClaimsMap(val reflect.Value) map[string]interface{} {
	claimsField := val.FieldByName("Claims")
	if !claimsField.IsValid() || claimsField.Kind() != reflect.Map || claimsField.IsNil() || claimsField.Type().Key().Kind() != reflect.String {
		return nil
	}
	claims, ok := claimsField.Interface().(map[string]interface{})
	if !ok {
		return nil
	}
	return claims
}

func claimString(claims map[string]interface{}, key string) string {
	v, ok := claims[key]
	if !ok || v == nil {
		return ""
	}
	str, _ := v.(string)
	return str
}

// trustedIssuers returns the OIDC issuers that re-anchor legacy owner checks in
// checkPermission: those the auth layer asserted into a bearer token's claims,
// else, for a federated STS session, the configured set.
func (h *S3TablesHandler) trustedIssuers(r *http.Request) []string {
	claims := requestClaims(r)
	if _, asserted := claims["seaweed:oidc-issuers"]; asserted {
		return strings.Fields(claimString(claims, "seaweed:oidc-issuers"))
	}
	if h.oidcIssuers != nil && sts.IsParentUserID(claimString(claims, "aws:userid")) {
		return h.oidcIssuers(r.Context())
	}
	return nil
}

// callerSubject returns the OIDC subject in the request identity's claims.
func callerSubject(r *http.Request) string {
	return claimString(requestClaims(r), "sub")
}

func requestClaims(r *http.Request) map[string]interface{} {
	identityRaw := s3_constants.GetIdentityFromContext(r)
	if identityRaw == nil {
		return nil
	}
	val := reflect.ValueOf(identityRaw)
	if val.Kind() == reflect.Ptr {
		val = val.Elem()
	}
	if val.Kind() != reflect.Struct {
		return nil
	}
	return identityClaimsMap(val)
}

// normalizePrincipalID collapses ARN and identity strings to a key that is stable within a single account.
// WARNING: this assumes identity names are unique per account; distinct principals such as
// arn:aws:iam::111:user/alice and arn:aws:iam::222:user/alice will both normalize to "alice".
// If future work adds multi-account support, revisit this function to include the account ID or full ARN
// so ownership checks remain correct.
func normalizePrincipalID(id string) string {
	id = strings.TrimSpace(id)
	if id == "" {
		return ""
	}
	// If this is an ARN (common for assumed roles), use the trailing segment as a
	// stable-ish principal key instead of embedding the full ARN in ownership fields.
	if strings.HasPrefix(id, "arn:") {
		if idx := strings.LastIndex(id, "/"); idx >= 0 && idx+1 < len(id) {
			return strings.TrimSpace(id[idx+1:])
		}
		if idx := strings.LastIndex(id, ":"); idx >= 0 && idx+1 < len(id) {
			return strings.TrimSpace(id[idx+1:])
		}
		return strings.TrimSpace(id)
	}
	return id
}

// getIdentityActions extracts the action list from the identity object in the request context.
// Uses reflection to avoid import cycles with s3api package.
func getIdentityActions(r *http.Request) []string {
	return identityActionList(r, "Actions")
}

func identityActionList(r *http.Request, field string) []string {
	val, ok := getIdentityStructValue(r)
	if !ok {
		return nil
	}
	actionsField := val.FieldByName(field)
	if !actionsField.IsValid() || actionsField.Kind() != reflect.Slice {
		return nil
	}

	// Convert actions to string slice
	actions := make([]string, actionsField.Len())
	for i := 0; i < actionsField.Len(); i++ {
		action := actionsField.Index(i)
		// Action is likely a custom type (e.g., type Action string)
		// Convert to string using String() or direct string conversion
		if action.Kind() == reflect.String {
			actions[i] = action.String()
		} else if action.CanInterface() {
			// Try to convert via fmt.Sprint
			actions[i] = fmt.Sprint(action.Interface())
		}
	}
	return actions
}

// Request/Response helpers

func (h *S3TablesHandler) readRequestBody(r *http.Request, v interface{}) error {
	defer r.Body.Close()

	// Limit request body size to prevent unbounded reads
	limitedReader := io.LimitReader(r.Body, MaxRequestBodySize+1)
	body, err := io.ReadAll(limitedReader)
	if err != nil {
		return fmt.Errorf("failed to read request body: %w", err)
	}

	// Check if body exceeds size limit
	if len(body) > MaxRequestBodySize {
		return fmt.Errorf("request body too large: exceeds maximum size of %d bytes", MaxRequestBodySize)
	}

	if len(body) == 0 {
		return nil
	}

	if err := json.Unmarshal(body, v); err != nil {
		return fmt.Errorf("failed to decode request: %w", err)
	}

	var metadata *TableMetadata
	switch req := v.(type) {
	case *CreateTableRequest:
		metadata = req.Metadata
	case *RegisterTableRequest:
		metadata = req.Metadata
	case *UpdateTableRequest:
		metadata = req.Metadata
	case *CreateViewRequest:
		metadata = req.Metadata
	case *UpdateViewRequest:
		metadata = req.Metadata
	}
	if metadata != nil && len(metadata.FullMetadata) > 0 {
		// as it is stored, which is without its white space
		var compact bytes.Buffer
		if err := json.Compact(&compact, metadata.FullMetadata); err != nil {
			return fmt.Errorf("invalid metadata: %w", err)
		}
		metadata.FullMetadata = compact.Bytes()
		if err := CheckMetadataNesting(metadata.FullMetadata); err != nil {
			return fmt.Errorf("invalid metadata: %w", err)
		}
	}

	return nil
}

// Response writing helpers

// writeRecordError answers the error of marshalRecord.
func (h *S3TablesHandler) writeRecordError(w http.ResponseWriter, err error, message string) {
	if errors.Is(err, ErrRecordTooLarge) {
		h.writeError(w, http.StatusBadRequest, ErrCodeInvalidRequest, err.Error())
		return
	}
	h.writeError(w, http.StatusInternalServerError, ErrCodeInternalError, message)
}

func (h *S3TablesHandler) writeJSON(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/x-amz-json-1.1")
	w.WriteHeader(status)
	if data != nil {
		encoder := json.NewEncoder(w)
		encoder.SetEscapeHTML(false) // as records are stored
		if err := encoder.Encode(data); err != nil {
			glog.Errorf("S3Tables: failed to encode response: %v", err)
		}
	}
}

// modelErrors names, for each code of this API, the exception the S3 Tables
// model declares for it. Codes that already are model names are not listed.
var modelErrors = map[string]string{
	ErrCodeNoSuchBucket:           ErrCodeNotFoundException,
	ErrCodeNoSuchNamespace:        ErrCodeNotFoundException,
	ErrCodeNoSuchTable:            ErrCodeNotFoundException,
	ErrCodeNoSuchView:             ErrCodeNotFoundException,
	ErrCodeNoSuchPolicy:           ErrCodeNotFoundException,
	ErrCodeBucketAlreadyExists:    "ConflictException",
	ErrCodeNamespaceAlreadyExists: "ConflictException",
	ErrCodeTableAlreadyExists:     "ConflictException",
	ErrCodeViewAlreadyExists:      "ConflictException",
	ErrCodeBucketNotEmpty:         "ConflictException",
	ErrCodeNamespaceNotEmpty:      "ConflictException",
	ErrCodeConflict:               "ConflictException",
	ErrCodeInvalidRequest:         ErrCodeBadRequestException,
	ErrCodeAccessDenied:           "ForbiddenException",
	ErrCodeInternalError:          ErrCodeInternalServerErrorException,
}

// SetErrorTypeHeader sets the header an AWS SDK reads to pick the exception it
// raises for code. The body keeps code itself.
func SetErrorTypeHeader(header http.Header, code string) {
	if name := modelErrors[code]; name != "" {
		header.Set("X-Amzn-ErrorType", name)
	}
}

func (h *S3TablesHandler) writeError(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/x-amz-json-1.1")
	SetErrorTypeHeader(w.Header(), code)
	w.WriteHeader(status)
	errorResponse := map[string]interface{}{
		"__type":  code,
		"message": message,
	}
	if err := json.NewEncoder(w).Encode(errorResponse); err != nil {
		glog.Errorf("S3Tables: failed to encode error response: %v", err)
	}
}

// ARN generation helpers

func (h *S3TablesHandler) generateTableBucketARN(ownerAccountID, bucketName string) string {
	return buildARN(h.region, ownerAccountID, fmt.Sprintf("bucket/%s", bucketName))
}

func (h *S3TablesHandler) generateTableARN(ownerAccountID, bucketName, tableID string) string {
	return buildARN(h.region, ownerAccountID, fmt.Sprintf("bucket/%s/table/%s", bucketName, tableID))
}

// bucketARNFromEntry is the ARN of the table bucket read as entry, or "", which
// every Resource matches in a Deny, when its metadata names no owner.
func (h *S3TablesHandler) bucketARNFromEntry(entry *filer_pb.Entry, bucketName string) string {
	var metadata tableBucketMetadata
	if json.Unmarshal(entry.Extended[ExtendedKeyMetadata], &metadata) != nil || metadata.OwnerAccountID == "" {
		return ""
	}
	return h.generateTableBucketARN(metadata.OwnerAccountID, bucketName)
}

func (h *S3TablesHandler) generateViewARN(ownerAccountID, bucketName, viewID string) string {
	return buildARN(h.region, ownerAccountID, fmt.Sprintf("bucket/%s/view/%s", bucketName, viewID))
}

// generateS3BucketARN builds the plain S3 ARN used for IAM resource matching.
func (h *S3TablesHandler) generateS3BucketARN(bucketName string) string {
	return fmt.Sprintf("arn:%s:s3:::%s", arnPartitionForRegion(h.region), bucketName)
}

func isAuthError(err error) bool {
	var authErr *AuthError
	return errors.As(err, &authErr) || errors.Is(err, ErrAccessDenied)
}

// authorizeAbsentTarget reports whether the caller may learn the target
// resolved to nothing, so a caller without a grant gets the same response a
// denied existing target would give. The bucket named by the target still
// applies its metadata and policy, and one that cannot be read refuses; with
// no bucket to evaluate, only an identity-level grant on the operation, the
// admin, or a default-allow deployment passes. A non-nil grant also passes an action it
// allows on the target's canonical ARN, unless a Deny on the bucket or the target vetoes it.
func (h *S3TablesHandler) authorizeAbsentTarget(r *http.Request, filerClient FilerClient, operation, bucketName, namespace, name, resourceARN string, grant iamGrant) bool {
	principal := h.getAccountID(r)
	if principal == "" {
		return false
	}

	var bucketOwner, ownerIdentity, bucketPolicy string
	var bucketTags map[string]string
	if bucketName != "" {
		bucketPath := GetTableBucketPath(bucketName)
		err := filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
			bucket, err := h.lookupEntry(r.Context(), client, bucketPath)
			if errors.Is(err, filer_pb.ErrNotFound) {
				return nil
			}
			if err != nil {
				return err
			}
			if data, err := extendedAttr(bucket, ExtendedKeyMetadata); err == nil {
				var meta tableBucketMetadata
				if json.Unmarshal(data, &meta) == nil {
					bucketOwner, ownerIdentity = meta.OwnerAccountID, meta.OwnerIdentity
				}
			}
			bucketPolicy = policyFromEntry(bucket)
			bucketTags, _ = tagsFromEntry(bucket)
			return nil
		})
		if err != nil {
			return false
		}
	}

	bucketARN := h.generateTableBucketARN(bucketOwner, bucketName)
	// Judge the target by the canonical ARN the surviving bucket resolves to:
	// the request ARN's account and region are the caller's to choose and must
	// not decide whether a policy Deny applies.
	canonicalARN := resourceARN
	if bucketOwner != "" {
		if name != "" {
			canonicalARN = h.generateTableARN(bucketOwner, bucketName, namespace+"/"+name)
		} else {
			canonicalARN = bucketARN
		}
	}
	ctx := &PolicyContext{
		TrustedIssuers:   h.trustedIssuers(r),
		Subject:          callerSubject(r),
		CallerArns:       callerArns(r),
		IsLocalAccountID: h.localAccountIDs,
		TableBucketName:  bucketName,
		Namespace:        namespace,
		TableName:        name,
		TableBucketTags:  bucketTags,
		IdentityActions:  getIdentityActions(r),
		ActionBoundary:   h.actionBoundaryFor(r),
		IdentityPolicy:   h.identityPolicyFor(r),
		isOwner:          h.ownerCheck(r, ownerIdentity),
		DefaultAllow:     h.defaultAllowFor(r),
	}
	if canonicalARN == bucketARN {
		ctx.ResourceTags = bucketTags
	}
	if resourceARN != "" &&
		deniedByPolicy(operation, principal, bucketPolicy, canonicalARN, ctx) {
		return false
	}
	if CheckTableOrBucketPermission(operation, principal, "", "", canonicalARN,
		bucketOwner, bucketPolicy, bucketARN, ctx) {
		return true
	}
	if bucketOwner == "" && checkPermission(operation, principal, "", "", resourceARN, ctx) {
		return true
	}
	return grant != nil && !matchesDenyStatement(operation, principal, bucketPolicy, bucketARN, ctx) &&
		!identityPolicyDenies(operation, bucketARN, ctx) &&
		!identityPolicyDenies(operation, canonicalARN, ctx) &&
		grant(operation, canonicalARN, ctx)
}

// knowsBucket reports whether a caller refused an operation on a table bucket
// may be told so: it owns the bucket or may read it. Any other caller gets the
// answer for a missing bucket.
func knowsBucket(principal, owner, bucketPolicy, bucketARN string, ctx *PolicyContext) bool {
	return isOwner(principal, owner, ctx) && withinActionBoundary("GetTableBucket", ctx) ||
		CheckPermissionWithContext("GetTableBucket", principal, owner, bucketPolicy, bucketARN, ctx)
}

// knowsTable is knowsBucket for a table.
func (h *S3TablesHandler) knowsTable(r *http.Request, filerClient FilerClient, table *filer_pb.Entry, ownerAccountID string, ctx *PolicyContext) bool {
	if isOwner(h.getAccountID(r), ownerAccountID, ctx) && withinActionBoundary("GetTable", ctx) {
		return true
	}
	mayRead, err := h.mayReadTable(r, filerClient, table, ctx.TableBucketName, ctx.Namespace, ctx.TableName, ownerAccountID)
	return err == nil && mayRead
}

func (h *S3TablesHandler) writeBucketDenied(w http.ResponseWriter, principal, owner, bucketPolicy, bucketARN string, ctx *PolicyContext, message string) {
	if knowsBucket(principal, owner, bucketPolicy, bucketARN, ctx) {
		h.writeError(w, http.StatusForbidden, ErrCodeAccessDenied, message)
	} else {
		h.writeError(w, http.StatusNotFound, ErrCodeNoSuchBucket, fmt.Sprintf("table bucket %s not found", ctx.TableBucketName))
	}
}

func (h *S3TablesHandler) writeTableDenied(w http.ResponseWriter, r *http.Request, filerClient FilerClient, table *filer_pb.Entry, ownerAccountID string, ctx *PolicyContext, message string) {
	if h.knowsTable(r, filerClient, table, ownerAccountID, ctx) {
		h.writeError(w, http.StatusForbidden, ErrCodeAccessDenied, message)
	} else {
		h.writeError(w, http.StatusNotFound, ErrCodeNoSuchTable, fmt.Sprintf("table %s not found", ctx.TableName))
	}
}

func (h *S3TablesHandler) readTags(ctx context.Context, client filer_pb.SeaweedFilerClient, path string) (map[string]string, error) {
	entry, err := h.lookupEntry(ctx, client, path)
	if err != nil {
		return nil, err
	}
	return tagsFromEntry(entry)
}

// tagsFromEntry is readTags on an entry already looked up.
func tagsFromEntry(entry *filer_pb.Entry) (map[string]string, error) {
	data, err := extendedAttr(entry, ExtendedKeyTags)
	if err != nil {
		return nil, nil
	}
	tags := make(map[string]string)
	if err := json.Unmarshal(data, &tags); err != nil {
		return nil, fmt.Errorf("failed to unmarshal tags: %w", err)
	}
	return tags, nil
}

func mapKeys(tags map[string]string) []string {
	if len(tags) == 0 {
		return nil
	}
	keys := make([]string, 0, len(tags))
	for key := range tags {
		keys = append(keys, key)
	}
	return keys
}
