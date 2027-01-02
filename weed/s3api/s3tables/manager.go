package s3tables

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// Manager provides reusable S3 Tables operations for shell/admin without HTTP routing.
type Manager struct {
	handler *S3TablesHandler
}

// NewManager creates a new Manager.
func NewManager() *Manager {
	m := &Manager{handler: NewS3TablesHandler()}
	// Default to allowing access when IAM is not configured
	m.handler.SetDefaultAllow(true)
	return m
}

// SetRegion sets the AWS region for ARN generation.
func (m *Manager) SetRegion(region string) {
	m.handler.SetRegion(region)
}

// SetAccountID sets the AWS account ID for ARN generation.
func (m *Manager) SetAccountID(accountID string) {
	m.handler.SetAccountID(accountID)
}

// SetDefaultAllow sets whether to allow access by default.
func (m *Manager) SetDefaultAllow(allow bool) {
	m.handler.SetDefaultAllow(allow)
}

// SetTrusted lets trusted local tooling (shell, admin console) bypass authorization.
func (m *Manager) SetTrusted(trusted bool) {
	m.handler.SetTrusted(trusted)
}

// SetLocalAccountChecker sets the handler's configured local account predicate.
func (m *Manager) SetLocalAccountChecker(fn func(string) bool) {
	m.handler.SetLocalAccountChecker(fn)
}

// SetSharedPrincipalChecker sets the handler's shared account predicate.
func (m *Manager) SetSharedPrincipalChecker(fn func(principal, name string) bool) {
	m.handler.SetSharedPrincipalChecker(fn)
}

// SetTrustedIssuerSource sets the handler's configured OIDC issuer source.
func (m *Manager) SetTrustedIssuerSource(fn func(context.Context) []string) {
	m.handler.SetTrustedIssuerSource(fn)
}

// SetIAMPolicyEvaluator sets the handler's attached IAM policy evaluator.
func (m *Manager) SetIAMPolicyEvaluator(evaluator IAMPolicyEvaluator) {
	m.handler.SetIAMPolicyEvaluator(evaluator)
}

// SetEncryptionChecker sets the handler's SSE-S3 availability predicate.
func (m *Manager) SetEncryptionChecker(fn func() bool) {
	m.handler.SetEncryptionChecker(fn)
}

// PrincipalFor resolves the caller of r the way the catalog's handlers do,
// so it matches the owner CreateTableBucket records. A nil request is the
// handler's account ID.
func (m *Manager) PrincipalFor(r *http.Request) string {
	if r == nil {
		return m.handler.accountID
	}
	return m.handler.getAccountID(r)
}

// PolicyContext builds the evaluation context a Manager call's synthesized
// request produces: the configured local-account predicate, the caller's own
// identity actions so admin and action grants resolve on privileges rather
// than the forwarded name, plus the open-by-default fallback only for a
// trusted caller or no resolved identity. A non-empty bucket lets an identity
// action scoped to that bucket apply, as the handlers do; ownerIdentity is the
// BucketOwnerIdentity of that bucket.
func (m *Manager) PolicyContext(r *http.Request, bucket, ownerIdentity string) *PolicyContext {
	r = r.WithContext(s3_constants.WithOneIdentity(r.Context()))
	ctx := &PolicyContext{IsLocalAccountID: m.handler.localAccountIDs, IdentityActions: getIdentityActions(r), ActionBoundary: m.handler.actionBoundaryFor(r),
		TrustedIssuers: m.handler.trustedIssuers(r), Subject: callerSubject(r), CallerArns: callerArns(r), TableBucketName: bucket,
		isOwner: m.handler.ownerCheck(r, ownerIdentity)}
	if m.handler.trusted || (m.handler.defaultAllow && s3_constants.GetIdentityNameFromContext(r) == "") {
		ctx.DefaultAllow = true
	}
	return ctx
}

type tableBucketCreatedAtKey struct{}

// WithTableBucketCreatedAt binds a DeleteTableBucket, CreateNamespace,
// DeleteNamespace, CreateTable, DeleteTable or tag operation run through
// Execute to the bucket created at createdAt, so a caller that authorized the
// bucket itself never writes into one created again under its name.
// In-process only: no wire request can carry it.
func WithTableBucketCreatedAt(ctx context.Context, createdAt time.Time) context.Context {
	return context.WithValue(ctx, tableBucketCreatedAtKey{}, createdAt)
}

type tableStagedAtKey struct{}

// WithTableStagedAt dates a CreateTable run through Execute from stagedAt, when
// a staged create handed out the table's location, so the files the engine
// wrote there before the commit are the table's. In-process only, like
// WithTableBucketCreatedAt.
func WithTableStagedAt(ctx context.Context, stagedAt time.Time) context.Context {
	return context.WithValue(ctx, tableStagedAtKey{}, stagedAt)
}

type namespaceCreatedAtKey struct{}

// WithNamespaceCreatedAt binds a CreateTable or CreateView run through Execute
// to the namespace created at createdAt. A delete of the namespace takes the
// metadata file staged in it along, so the file is not registered in one
// created again under its name. In-process only, like WithTableBucketCreatedAt.
func WithNamespaceCreatedAt(ctx context.Context, createdAt time.Time) context.Context {
	return context.WithValue(ctx, namespaceCreatedAtKey{}, createdAt)
}

// boundNamespace returns the creation time of the namespace ctx binds the
// request to, or createdAt when it binds none.
func boundNamespace(ctx context.Context, createdAt time.Time) time.Time {
	if want, ok := ctx.Value(namespaceCreatedAtKey{}).(time.Time); ok {
		return want
	}
	return createdAt
}

// boundTableBucket returns the bucket creation time ctx binds the request to.
func boundTableBucket(ctx context.Context) (time.Time, bool) {
	createdAt, ok := ctx.Value(tableBucketCreatedAtKey{}).(time.Time)
	return createdAt, ok
}

// otherTableBucket reports whether ctx binds the request to a bucket other
// than the one created at createdAt.
func otherTableBucket(ctx context.Context, createdAt time.Time) bool {
	want, ok := boundTableBucket(ctx)
	return ok && !createdAt.Equal(want)
}

// AbortWhenIdentityGone has authenticator, if it can, abort the request that handler
// serves once its identity is gone, and keep the identity in its context up to date.
// It is called before the request authenticates.
func AbortWhenIdentityGone(authenticator any, handler http.HandlerFunc) http.HandlerFunc {
	if tracker, ok := authenticator.(interface {
		AbortWhenIdentityGone(http.HandlerFunc) http.HandlerFunc
	}); ok {
		return tracker.AbortWhenIdentityGone(handler)
	}
	return handler
}

// Execute runs an S3 Tables operation and decodes the response into resp (if provided).
func (m *Manager) Execute(ctx context.Context, filerClient FilerClient, operation string, req interface{}, resp interface{}, identity string) error {
	body, err := json.Marshal(req)
	if err != nil {
		return err
	}
	httpReq, err := newManagerRequest(ctx, operation, body, identity)
	if err != nil {
		return err
	}
	recorder := httptest.NewRecorder()
	m.handler.HandleRequest(recorder, httpReq, filerClient)
	return decodeS3TablesHTTPResponse(recorder, resp)
}

// NamespaceExists reports whether the bucket holds the namespace. It checks no
// permission: ask only for a caller that a listing there has just let in.
func (m *Manager) NamespaceExists(ctx context.Context, filerClient FilerClient, bucketName string, namespace []string) (bool, error) {
	name, err := validateNamespace(namespace)
	if err != nil {
		return false, err
	}
	_, _, err = m.handler.loadNamespaceMetadata(ctx, filerClient, bucketName, name)
	if errors.Is(err, filer_pb.ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}

// AuthorizeCreateTable checks that identity may create the table the request
// describes, without creating anything. A deferred create (Iceberg
// stage-create) writes into the table bucket long before it registers the
// table, so it passes this gate first. It returns the creation time of the
// namespace it checked, for WithNamespaceCreatedAt.
func (m *Manager) AuthorizeCreateTable(ctx context.Context, filerClient FilerClient, req *CreateTableRequest, identity string) (time.Time, error) {
	return m.authorizeCreateTable(ctx, filerClient, "CreateTable", req, identity)
}

func (m *Manager) authorizeCreateTable(ctx context.Context, filerClient FilerClient, operation string, req *CreateTableRequest, identity string) (time.Time, error) {
	httpReq, err := newManagerRequest(ctx, operation, nil, identity)
	if err != nil {
		return time.Time{}, err
	}
	recorder := httptest.NewRecorder()
	target, authErr := m.handler.authorizeCreateTable(recorder, httpReq, filerClient, operation, req.TableBucketARN, req.Namespace, req.Name, req.Tags, req.AllowMissingNamespace)
	if authErr == nil {
		if err := m.handler.checkVectorNamespaceWrite(ctx, filerClient, target.bucketName, req.Namespace); err != nil {
			return time.Time{}, err
		}
		if req.MetadataLocation == "" {
			return target.namespaceCreatedAt, nil
		}
		tablePath := GetTablePath(target.bucketName, target.namespaceName, target.tableName)
		if authErr = ValidateMetadataLocation(req.Format, req.MetadataLocation, target.bucketName, target.namespaceName); authErr != nil {
			m.handler.writeError(recorder, http.StatusBadRequest, ErrCodeInvalidRequest, authErr.Error())
		} else if authErr = m.handler.refuseClaimedLocation(recorder, httpReq, filerClient, target.bucketName, tablePath, CatalogRecordRoot(target.bucketName, tablePath, req.Format, req.MetadataLocation, "")); authErr == nil {
			return target.namespaceCreatedAt, nil
		}
	}
	if decoded := decodeS3TablesHTTPResponse(recorder, nil); decoded != nil {
		return time.Time{}, decoded
	}
	return time.Time{}, authErr
}

// AuthorizeRegisterTable checks that identity may register the table the
// request describes, without registering anything: that it may create the table
// and read the files there. A catalog asks before it reads any of them.
func (m *Manager) AuthorizeRegisterTable(ctx context.Context, filerClient FilerClient, req *CreateTableRequest, identity string) error {
	if _, err := m.authorizeCreateTable(ctx, filerClient, "RegisterTable", req, identity); err != nil {
		return err
	}
	bucketName, err := parseBucketNameFromARN(req.TableBucketARN)
	if err != nil {
		return err
	}
	httpReq, err := newManagerRequest(ctx, "RegisterTable", nil, identity)
	if err != nil {
		return err
	}
	recorder := httptest.NewRecorder()
	root := CatalogRecordRoot(bucketName, "", req.Format, req.MetadataLocation, "")
	if authErr := m.handler.refuseUnreadableFiles(recorder, httpReq, bucketName, root, req.MetadataLocation); authErr != nil {
		return decodeS3TablesHTTPResponse(recorder, nil)
	}
	return nil
}

// AuthorizeUpdateTable checks that identity may update the table the request
// describes, without updating anything. Credential vending gates on the same
// permission a commit needs. location is where the caller's earlier read of the
// name put the table's files: a table elsewhere took the name since, and the
// answer is a conflict.
func (m *Manager) AuthorizeUpdateTable(ctx context.Context, filerClient FilerClient, req *UpdateTableRequest, location, identity string) error {
	httpReq, err := newManagerRequest(ctx, "UpdateTable", nil, identity)
	if err != nil {
		return err
	}
	recorder := httptest.NewRecorder()
	target, authErr := m.handler.authorizeUpdateTable(recorder, httpReq, filerClient, req, "UpdateTable")
	if authErr == nil {
		return target.metadata.requireLocation(location, target.bucketName, target.namespaceName, target.tableName)
	}
	if decoded := decodeS3TablesHTTPResponse(recorder, nil); decoded != nil {
		return decoded
	}
	return authErr
}

// AuthorizeCreateView checks that identity may create the view the request
// describes at its metadata location, without creating anything. It returns the
// creation time of the namespace it checked, for WithNamespaceCreatedAt.
func (m *Manager) AuthorizeCreateView(ctx context.Context, filerClient FilerClient, req *CreateViewRequest, identity string) (time.Time, error) {
	httpReq, err := newManagerRequest(ctx, "CreateView", nil, identity)
	if err != nil {
		return time.Time{}, err
	}
	recorder := httptest.NewRecorder()
	target, authErr := m.handler.authorizeCreateView(recorder, httpReq, filerClient, req)
	if authErr == nil {
		viewPath := GetTablePath(target.bucketName, target.namespaceName, target.viewName)
		if authErr = ValidateMetadataLocation(FormatIceberg, req.MetadataLocation, target.bucketName, target.namespaceName); authErr != nil {
			m.handler.writeError(recorder, http.StatusBadRequest, ErrCodeInvalidRequest, authErr.Error())
		} else if authErr = m.handler.refuseClaimedLocation(recorder, httpReq, filerClient, target.bucketName, viewPath, CatalogRecordRoot(target.bucketName, viewPath, FormatIceberg, req.MetadataLocation, "")); authErr == nil {
			return target.namespaceCreatedAt, nil
		}
	}
	if decoded := decodeS3TablesHTTPResponse(recorder, nil); decoded != nil {
		return time.Time{}, decoded
	}
	return time.Time{}, authErr
}

// AuthorizeUpdateView checks that identity may update the view the request
// describes, without updating anything. location is as for AuthorizeUpdateTable.
func (m *Manager) AuthorizeUpdateView(ctx context.Context, filerClient FilerClient, req *UpdateViewRequest, location, identity string) error {
	httpReq, err := newManagerRequest(ctx, "UpdateView", nil, identity)
	if err != nil {
		return err
	}
	recorder := httptest.NewRecorder()
	target, authErr := m.handler.authorizeUpdateView(recorder, httpReq, filerClient, req)
	if authErr == nil {
		return target.metadata.requireLocation(location, target.bucketName, target.namespaceName, target.viewName)
	}
	if decoded := decodeS3TablesHTTPResponse(recorder, nil); decoded != nil {
		return decoded
	}
	return authErr
}

// TableDataAccess reports whether identity may read, and whether it may also
// write, the files of a table or view as far as a Deny on GetTableData and
// PutTableData goes. What grants access to them is GetTable and UpdateTable, so
// no policy has to allow these two. location is as for AuthorizeUpdateTable, or
// empty for a staged table, which has no record yet.
func (m *Manager) TableDataAccess(ctx context.Context, filerClient FilerClient, tableBucketARN string, namespace []string, name, location, identity string) (read, write bool, err error) {
	bucketName, namespaceName, name, err := m.handler.parseViewRef(tableBucketARN, namespace, name)
	if err != nil {
		return false, false, err
	}
	httpReq, err := newManagerRequest(ctx, "GetTableData", nil, identity)
	if err != nil {
		return false, false, err
	}
	return m.handler.tableDataAccess(httpReq, filerClient, bucketName, namespaceName, name, location)
}

// GetTableBucketEntry runs GetTableBucket and also returns the attributes of
// the bucket entry it read, so a caller needing more of them than the record
// holds does not look the bucket up again. The record and its attributes come
// from the same read, and the answers are GetTableBucket's.
func (m *Manager) GetTableBucketEntry(ctx context.Context, filerClient FilerClient, req *GetTableBucketRequest, identity string) (*GetTableBucketResponse, map[string][]byte, error) {
	httpReq, err := newManagerRequest(ctx, "GetTableBucket", nil, identity)
	if err != nil {
		return nil, nil, err
	}
	recorder := httptest.NewRecorder()
	if req.TableBucketARN == "" {
		m.handler.writeError(recorder, http.StatusBadRequest, ErrCodeInvalidRequest, "tableBucketARN is required")
		return nil, nil, decodeS3TablesHTTPResponse(recorder, nil)
	}
	bucketName, err := parseBucketNameFromARN(req.TableBucketARN)
	if err != nil {
		m.handler.writeError(recorder, http.StatusBadRequest, ErrCodeInvalidRequest, err.Error())
		return nil, nil, decodeS3TablesHTTPResponse(recorder, nil)
	}
	resp, entry, getErr := m.handler.getTableBucket(recorder, httpReq, filerClient, bucketName)
	if getErr == nil {
		return resp, entry.Extended, nil
	}
	logRequestError("GetTableBucket", recorder.Code, getErr)
	if decoded := decodeS3TablesHTTPResponse(recorder, nil); decoded != nil {
		return nil, nil, decoded
	}
	return nil, nil, getErr
}

type callerKey struct{}

// WithCaller makes the requests a Manager builds under ctx carry r's client
// address, TLS state and request headers that policy conditions read, so an
// operation run for r is judged as r itself would be. All of them are judged as
// of now.
func WithCaller(ctx context.Context, r *http.Request) context.Context {
	caller := &http.Request{RemoteAddr: r.RemoteAddr, TLS: r.TLS, Header: make(http.Header)}
	for _, key := range []string{"X-Forwarded-For", "X-Real-Ip", "User-Agent", "Referer", "X-Amz-Content-Sha256"} {
		if values := r.Header.Values(key); len(values) > 0 {
			caller.Header[key] = values
		}
	}
	ctx = policy_engine.WithRequestTime(ctx, time.Now())
	return context.WithValue(ctx, callerKey{}, caller)
}

type callerSessionKey struct{}

// WithCallerSession makes the requests a Manager builds under ctx carry the
// signature and the session token of r, so the policies of the session and its
// role apply to them. r must have been authenticated by its signature: what an
// authentication ignored does not count. A nil r takes the session away again.
func WithCallerSession(ctx context.Context, r *http.Request) context.Context {
	token := ""
	if r != nil {
		token = extractSessionToken(r)
		ctx = policy_engine.WithSignatureOf(ctx, r)
	}
	return context.WithValue(ctx, callerSessionKey{}, token)
}

func newManagerRequest(ctx context.Context, operation string, body []byte, identity string) (*http.Request, error) {
	httpReq, err := http.NewRequestWithContext(s3_constants.WithOneIdentity(ctx), http.MethodPost, "/", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	if caller, ok := ctx.Value(callerKey{}).(*http.Request); ok {
		httpReq.RemoteAddr = caller.RemoteAddr
		httpReq.TLS = caller.TLS
		httpReq.Header = caller.Header.Clone()
	}
	if token, _ := ctx.Value(callerSessionKey{}).(string); token != "" {
		httpReq.Header.Set(s3_constants.SeaweedFSSessionTokenHeader, token)
	}
	httpReq.Header.Set("Content-Type", "application/x-amz-json-1.1")
	httpReq.Header.Set("X-Amz-Target", "S3Tables."+operation)
	if identity != "" {
		httpReq.Header.Set(s3_constants.AmzAccountId, identity)
		httpReq = httpReq.WithContext(s3_constants.SetIdentityNameInContext(httpReq.Context(), identity))
	}
	return httpReq, nil
}

func decodeS3TablesHTTPResponse(recorder *httptest.ResponseRecorder, resp interface{}) error {
	result := recorder.Result()
	defer result.Body.Close()
	data, err := io.ReadAll(result.Body)
	if err != nil {
		return err
	}
	if result.StatusCode >= http.StatusBadRequest {
		var errResp S3TablesError
		if len(data) > 0 {
			if jsonErr := json.Unmarshal(data, &errResp); jsonErr == nil && (errResp.Type != "" || errResp.Message != "") {
				return &errResp
			}
		}
		return &S3TablesError{Type: ErrCodeInternalError, Message: string(bytes.TrimSpace(data))}
	}
	if resp == nil || len(data) == 0 {
		return nil
	}
	if err := json.Unmarshal(data, resp); err != nil {
		return err
	}
	return nil
}

// ManagerClient adapts a SeaweedFilerClient to the FilerClient interface.
type ManagerClient struct {
	client filer_pb.SeaweedFilerClient
}

// NewManagerClient wraps a filer client.
func NewManagerClient(client filer_pb.SeaweedFilerClient) *ManagerClient {
	return &ManagerClient{client: client}
}

// WithFilerClient implements FilerClient.
func (m *ManagerClient) WithFilerClient(streamingMode bool, fn func(client filer_pb.SeaweedFilerClient) error) error {
	if m.client == nil {
		return errors.New("nil filer client")
	}
	return fn(m.client)
}
