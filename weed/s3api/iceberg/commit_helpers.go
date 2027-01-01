package iceberg

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"path"
	"strings"
	"time"

	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

const requirementAssertCreate = "assert-create"

// sleepBeforeCommitRetry backs off between commit attempts, jittered so that
// writers that collided do not line up again on the next try.
func sleepBeforeCommitRetry(attempt int) {
	jitter := time.Duration(rand.Int64N(int64(25 * time.Millisecond)))
	time.Sleep(time.Duration(50*attempt)*time.Millisecond + jitter)
}

// stageOwnedMetadata writes the metadata file a commit will point the catalog
// at, returning the name and location it landed on and the token it was tagged
// with, which discardStagedMetadata needs to remove it. The exclusive create keeps
// one writer from overwriting another's file; when the name is already taken
// the metadata goes to a unique one instead of failing, because the file there
// may be an orphan left by an interrupted commit, and refusing would wedge the
// table until an orphan sweep ran. The catalog pointer, not the file name,
// decides which commit won. This mirrors how the maintenance worker stages its
// own metadata.
func (s *Server) stageOwnedMetadata(ctx context.Context, metadataBucket, metadataPath, location, metadataFileName string, metadataBytes []byte) (string, string, string, error) {
	token := uuid.NewString()
	extended := map[string][]byte{stageTokenKey: []byte(token)}
	err := s.saveMetadataBlob(ctx, metadataBucket, metadataPath, metadataFileName, metadataBytes, "application/json", true, extended)
	if errors.Is(err, filer_pb.ErrEntryAlreadyExists) {
		// v{N}-{uuid}, a form both the catalog and the maintenance worker
		// still read the version from.
		metadataFileName = fmt.Sprintf("%s-%s.metadata.json", strings.TrimSuffix(metadataFileName, ".metadata.json"), uuid.NewString())
		glog.V(1).Infof("Iceberg: metadata file already staged for %s, using %s", location, metadataFileName)
		err = s.saveMetadataBlob(ctx, metadataBucket, metadataPath, metadataFileName, metadataBytes, "application/json", true, extended)
	}
	if err != nil {
		return "", "", "", err
	}
	return metadataFileName, fmt.Sprintf("%s/metadata/%s", strings.TrimSuffix(location, "/"), metadataFileName), token, nil
}

// discardStagedMetadata removes a metadata file this request staged and the
// catalog will never point at; call it only once the catalog refused the file
// (registrationRefused). metadataFileName and token must be what
// stageOwnedMetadata returned. The name alone does not identify the file: the
// path can be reused once this request's file is gone — the table dropped and
// its directory purged, then a new create staging the same v1.metadata.json —
// so the delete goes through only while the entry still carries this
// request's token, and a replacement is left alone. So are a file under Object
// Lock and one that the record at recordPath names. A client that disconnected
// does not stop it. It reports whether the file is gone.
func (s *Server) discardStagedMetadata(ctx context.Context, recordPath, metadataBucket, metadataPath, metadataFileName, metadataLocation, token string) bool {
	ctx = context.WithoutCancel(ctx)
	named, err := s.recordNames(ctx, recordPath, metadataLocation)
	if err != nil {
		glog.Warningf("Iceberg: keeping metadata file %s, cannot read %s: %v", metadataLocation, recordPath, err)
		return false
	}
	if named {
		glog.Warningf("Iceberg: keeping metadata file %s, %s points at it", metadataLocation, recordPath)
		return false
	}
	err = s.deleteStagedMetadataFile(ctx, metadataBucket, metadataPath, metadataFileName, token)
	if errors.Is(err, errStagedFileKept) {
		glog.V(1).Infof("Iceberg: keeping metadata file %s: %v", metadataLocation, err)
		return false
	}
	if err != nil {
		glog.V(1).Infof("Iceberg: failed to cleanup metadata file %s after the catalog refused it: %v", metadataLocation, err)
	}
	return err == nil
}

// recordNames reports whether the catalog record at recordPath points at
// metadataLocation.
func (s *Server) recordNames(ctx context.Context, recordPath, metadataLocation string) (bool, error) {
	opCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var data []byte
	err := s.filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		resp, err := filer_pb.LookupEntry(opCtx, client, &filer_pb.LookupDirectoryEntryRequest{
			Directory: path.Dir(recordPath),
			Name:      path.Base(recordPath),
		})
		if err == nil {
			data = resp.Entry.Extended[s3tables.ExtendedKeyMetadata]
		}
		return err
	})
	if errors.Is(err, filer_pb.ErrNotFound) || err == nil && len(data) == 0 {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var record struct {
		MetadataLocation string `json:"metadataLocation"`
	}
	if err := json.Unmarshal(data, &record); err != nil {
		return false, err
	}
	return record.MetadataLocation == metadataLocation, nil
}

// registrationRefused reports whether a failed registration, or a failed
// update of a record, was refused before any record pointing at the staged file
// became visible, so the file can go. A name already taken, a conflict, and any other 4xx are refused that way:
// the create wrote nothing, or backed out what it wrote, or lost its
// still-hidden record to another create. One conflict is not: a create whose
// record was already visible, and was updated or renamed away before the
// create could back it out, leaves that record in place — under the original
// name or another — still pointing at the file. A transport failure or 5xx is
// not a refusal either: the record may have been written before the error
// surfaced.
func registrationRefused(err error) bool {
	if s3tables.IsPublishedTableChanged(err) {
		return false
	}
	if isS3TablesConflict(err) || isS3TablesAlreadyExists(err) {
		return true
	}
	status, _, _ := classifyManagerError(err)
	return status >= 400 && status < 500
}

type icebergRequestError struct {
	status  int
	errType string
	message string
}

func (e *icebergRequestError) Error() string {
	return fmt.Sprintf("%s: %s", e.errType, e.message)
}

type createOnCommitInput struct {
	bucketARN         string
	markerBucket      string
	namespace         []string
	tableName         string
	identityName      string
	location          string
	tableUUID         uuid.UUID
	baseMetadata      table.Metadata
	baseMetadataLoc   string
	baseMetadataVer   int
	updates           table.Updates
	statisticsUpdates []statisticsUpdate
	stagedAt          time.Time
	repair            *manifestRepair // of the files that updates refer to
}

func isS3TablesConflict(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, s3tables.ErrVersionTokenMismatch) {
		return true
	}
	var tableErr *s3tables.S3TablesError
	return errors.As(err, &tableErr) && tableErr.Type == s3tables.ErrCodeConflict
}

// commitConflictMessage is the reason a commit conflict reports: rows the
// table admitted are still pending, or the version token is stale.
func commitConflictMessage(err error) string {
	var tableErr *s3tables.S3TablesError
	if errors.As(err, &tableErr) && strings.Contains(tableErr.Message, s3tables.ErrRowsPending.Error()) {
		return tableErr.Message
	}
	if errors.Is(err, s3tables.ErrRowsPending) {
		return err.Error()
	}
	return "Version token mismatch"
}

func isS3TablesNotFound(err error) bool {
	if err == nil {
		return false
	}
	if strings.Contains(strings.ToLower(err.Error()), "not found") {
		return true
	}
	var tableErr *s3tables.S3TablesError
	return errors.As(err, &tableErr) &&
		(tableErr.Type == s3tables.ErrCodeNoSuchTable || tableErr.Type == s3tables.ErrCodeNoSuchNamespace || strings.Contains(strings.ToLower(tableErr.Message), "not found"))
}

func hasAssertCreateRequirement(requirements table.Requirements) bool {
	for _, requirement := range requirements {
		if requirement.GetType() == requirementAssertCreate {
			return true
		}
	}
	return false
}

// isS3TablesAlreadyExists reports whether err says the name is already taken.
// A typed error says so through its code alone: a server fault whose message
// happens to mention an existing entry is still a server fault, and taking it
// for a refusal would answer 409 and discard a file the catalog may point at.
// Only an untyped error is read by its message.
func isS3TablesAlreadyExists(err error) bool {
	if err == nil {
		return false
	}
	var tableErr *s3tables.S3TablesError
	if errors.As(err, &tableErr) {
		return tableErr.Type == s3tables.ErrCodeTableAlreadyExists || tableErr.Type == s3tables.ErrCodeNamespaceAlreadyExists
	}
	return strings.Contains(strings.ToLower(err.Error()), "already exists")
}

// buildCommitMetadata applies a commit's updates to the metadata it builds on.
func buildCommitMetadata(base table.Metadata, baseLocation string, updates table.Updates) (table.Metadata, *icebergRequestError) {
	builder, err := table.MetadataBuilderFromBase(base, baseLocation)
	if err != nil {
		return nil, &icebergRequestError{
			status:  http.StatusInternalServerError,
			errType: "InternalServerError",
			message: "Failed to create metadata builder: " + err.Error(),
		}
	}
	for _, update := range updates {
		if err := update.Apply(builder); err != nil {
			return nil, &icebergRequestError{
				status:  http.StatusBadRequest,
				errType: "BadRequestException",
				message: "Failed to apply update: " + err.Error(),
			}
		}
	}

	newMetadata, err := builder.Build()
	if err != nil {
		return nil, &icebergRequestError{
			status:  http.StatusBadRequest,
			errType: "BadRequestException",
			message: "Failed to build new metadata: " + err.Error(),
		}
	}
	return newMetadata, nil
}

func (s *Server) finalizeCreateOnCommit(ctx context.Context, input createOnCommitInput) (*CommitTableResponse, *icebergRequestError) {
	newMetadata, reqErr := buildCommitMetadata(input.baseMetadata, input.baseMetadataLoc, input.updates)
	if reqErr != nil {
		return nil, reqErr
	}

	metadataVersion := input.baseMetadataVer + 1
	if metadataVersion <= 0 {
		metadataVersion = 1
	}
	metadataFileName := fmt.Sprintf("v%d.metadata.json", metadataVersion)

	metadataBytes, err := json.Marshal(newMetadata)
	if err != nil {
		return nil, &icebergRequestError{
			status:  http.StatusInternalServerError,
			errType: "InternalServerError",
			message: "Failed to serialize metadata: " + err.Error(),
		}
	}
	metadataBytes, err = applyStatisticsUpdates(metadataBytes, input.statisticsUpdates)
	if err != nil {
		return nil, &icebergRequestError{
			status:  http.StatusBadRequest,
			errType: "BadRequestException",
			message: "Failed to apply statistics updates: " + err.Error(),
		}
	}
	metadataBytes = refreshDefaultNameMapping(metadataBytes, newMetadata)
	// Same spec-compliance fixup we apply on create-table; ensures
	// v{N}.metadata.json files written through this create-on-commit path are
	// also readable by strict Iceberg clients reading directly from S3.
	metadataBytes = ensureMetadataSpecCompliance(metadataBytes)
	if err := s3tables.CheckMetadataNesting(metadataBytes); err != nil {
		return nil, &icebergRequestError{http.StatusBadRequest, "BadRequestException", err.Error()}
	}
	newMetadata, err = table.ParseMetadataBytes(metadataBytes)
	if err != nil {
		return nil, &icebergRequestError{
			status:  http.StatusInternalServerError,
			errType: "InternalServerError",
			message: "Failed to parse committed metadata: " + err.Error(),
		}
	}

	if strings.TrimSuffix(newMetadata.Location(), "/") != strings.TrimSuffix(input.location, "/") {
		return nil, &icebergRequestError{
			status:  http.StatusBadRequest,
			errType: "BadRequestException",
			message: s3tables.ErrClientTableLocation.Error(),
		}
	}
	metadataBucket, metadataPath, err := parseS3Location(input.location)
	if err != nil {
		return nil, &icebergRequestError{
			status:  http.StatusInternalServerError,
			errType: "InternalServerError",
			message: "Invalid table location: " + err.Error(),
		}
	}
	if err := confineMetadataLocation(metadataBucket, metadataPath, input.markerBucket); err != nil {
		return nil, &icebergRequestError{
			status:  http.StatusBadRequest,
			errType: "BadRequestException",
			message: err.Error(),
		}
	}
	// Two creators racing for the same table both pick this name. Staging it
	// exclusively gives each its own file, so the loser can discard its file
	// below without deleting the one the winner's record points at.
	metadataFileName, newMetadataLocation, stageToken, err := s.stageOwnedMetadata(ctx, metadataBucket, metadataPath, input.location, metadataFileName, metadataBytes)
	if err != nil {
		return nil, &icebergRequestError{
			status:  http.StatusInternalServerError,
			errType: "InternalServerError",
			message: "Failed to save metadata file: " + err.Error(),
		}
	}

	createReq := &s3tables.CreateTableRequest{
		TableBucketARN: input.bucketARN,
		Namespace:      input.namespace,
		Name:           input.tableName,
		Format:         "ICEBERG",
		Metadata: &s3tables.TableMetadata{
			Iceberg: &s3tables.IcebergMetadata{
				TableUUID: input.tableUUID.String(),
			},
			FullMetadata: metadataBytes,
		},
		MetadataVersion:  metadataVersion,
		MetadataLocation: newMetadataLocation,
	}
	var createResp s3tables.CreateTableResponse
	createCtx := ctx
	if !input.stagedAt.IsZero() {
		createCtx = s3tables.WithTableStagedAt(ctx, input.stagedAt)
	}
	createErr := s.filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		mgrClient := s3tables.NewManagerClient(client)
		return s.tablesManager.Execute(s3tables.WithCatalogAssignedLocation(createCtx), mgrClient, "CreateTable", createReq, &createResp, input.identityName)
	})
	tableCreatedConcurrently := &icebergRequestError{
		status:  http.StatusConflict,
		errType: "CommitFailedException",
		message: "Table was created concurrently",
	}
	recordPath := s3tables.GetTablePath(input.markerBucket, flattenNamespacePath(input.namespace), input.tableName)
	if createErr != nil {
		if !registrationRefused(createErr) ||
			!s.discardStagedMetadata(ctx, recordPath, metadataBucket, metadataPath, metadataFileName, newMetadataLocation, stageToken) {
			input.repair.keep()
		}
		var tableErr *s3tables.S3TablesError
		if errors.As(createErr, &tableErr) && strings.HasPrefix(tableErr.Message, "a view named ") {
			return nil, &icebergRequestError{http.StatusConflict, "CommitFailedException", "View with same name already exists: " + fullName(input.namespace, input.tableName)}
		}
		if isS3TablesConflict(createErr) || isS3TablesAlreadyExists(createErr) {
			return nil, tableCreatedConcurrently
		}
		glog.Errorf("Iceberg: CommitTable CreateTable error: %v", createErr)
		return nil, &icebergRequestError{
			status:  http.StatusInternalServerError,
			errType: "InternalServerError",
			message: "Failed to commit table creation: " + createErr.Error(),
		}
	}
	// A name that already holds a table is answered with that table's own
	// location rather than an error: another creator won the race. That
	// location is empty for a table registered without one.
	if createResp.MetadataLocation != newMetadataLocation {
		if !s.discardStagedMetadata(ctx, recordPath, metadataBucket, metadataPath, metadataFileName, newMetadataLocation, stageToken) {
			input.repair.keep()
		}
		return nil, tableCreatedConcurrently
	}
	input.repair.keep()

	markerBucket := input.markerBucket
	if markerBucket == "" {
		markerBucket = metadataBucket
	}
	if markerErr := s.deleteStageCreateMarkers(ctx, markerBucket, input.namespace, input.tableName, input.location); markerErr != nil {
		glog.V(1).Infof("Iceberg: failed to cleanup stage-create markers for %s.%s after finalize: %v", flattenNamespacePath(input.namespace), input.tableName, markerErr)
	}

	return &CommitTableResponse{
		MetadataLocation: newMetadataLocation,
		Metadata:         newMetadata,
	}, nil
}

// Manager requests are size-capped like registrations, so a commit whose new
// metadata is too large to ride along flips the pointer by location alone —
// the staged file already holds it. The record's stored copy must be cleared
// with it, or loads would keep serving the pre-commit bytes.
func fitUpdateTableRequest(req *s3tables.UpdateTableRequest) {
	if req.Metadata == nil || len(req.Metadata.FullMetadata) == 0 {
		return
	}
	if body, err := json.Marshal(req); err == nil && len(body) <= s3tables.MaxRequestBodySize {
		return
	}
	req.Metadata = &s3tables.TableMetadata{Iceberg: req.Metadata.Iceberg}
	req.ClearFullMetadata = true
}

// authorizeCommit asks the S3 Tables layer, before anything is written, whether
// the caller may update the table. Both commit paths stage the new metadata
// file in the table's directory before UpdateTable authorizes the pointer
// flip, so without this gate a caller who may only read the table could still
// make the server write and delete files under it. location is the directory the
// commit stages in, so the answer is for the table that was read. UpdateTable
// decides again when the pointer flips.
func (s *Server) authorizeCommit(ctx context.Context, bucketARN string, namespace []string, tableName, location, identityName string) *icebergRequestError {
	err := s.filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		return s.tablesManager.AuthorizeUpdateTable(ctx, s3tables.NewManagerClient(client), &s3tables.UpdateTableRequest{
			TableBucketARN: bucketARN,
			Namespace:      namespace,
			Name:           tableName,
		}, location, identityName)
	})
	if err == nil {
		bucketName, _ := s3tables.ParseBucketNameFromARN(bucketARN)
		err = s.tablesManager.CheckVectorNamespaceWrite(ctx, s.filerClient, bucketName, namespace)
	}
	if err == nil {
		return nil
	}
	var tableErr *s3tables.S3TablesError
	if errors.As(err, &tableErr) {
		switch tableErr.Type {
		case s3tables.ErrCodeAccessDenied:
			return &icebergRequestError{http.StatusForbidden, "ForbiddenException", fmt.Sprintf("Not authorized to commit to table %s", tableName)}
		case s3tables.ErrCodeNoSuchTable, s3tables.ErrCodeNoSuchNamespace:
			return &icebergRequestError{http.StatusNotFound, "NoSuchTableException", "Table does not exist: " + fullName(namespace, tableName)}
		case s3tables.ErrCodeConflict:
			return &icebergRequestError{http.StatusConflict, "CommitFailedException", tableErr.Message}
		}
	}
	glog.V(1).Infof("Iceberg: commit authorization for %s failed: %v", tableName, err)
	return &icebergRequestError{http.StatusInternalServerError, "InternalServerError", "Failed to authorize commit: " + err.Error()}
}

// authorizeViewCommit is authorizeCommit for a view, whose update path stages
// its metadata file before UpdateView authorizes the pointer flip.
func (s *Server) authorizeViewCommit(ctx context.Context, bucketARN string, namespace []string, viewName, location, identityName string) *icebergRequestError {
	err := s.filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		return s.tablesManager.AuthorizeUpdateView(ctx, s3tables.NewManagerClient(client), &s3tables.UpdateViewRequest{
			TableBucketARN: bucketARN,
			Namespace:      namespace,
			Name:           viewName,
		}, location, identityName)
	})
	if err == nil {
		return nil
	}
	var tableErr *s3tables.S3TablesError
	if errors.As(err, &tableErr) {
		switch tableErr.Type {
		case s3tables.ErrCodeAccessDenied:
			return &icebergRequestError{http.StatusForbidden, "ForbiddenException", fmt.Sprintf("Not authorized to commit to view %s", viewName)}
		case s3tables.ErrCodeNoSuchView, s3tables.ErrCodeNoSuchNamespace:
			return &icebergRequestError{http.StatusNotFound, "NoSuchViewException", "View does not exist: " + fullName(namespace, viewName)}
		case s3tables.ErrCodeConflict:
			return &icebergRequestError{http.StatusConflict, "CommitFailedException", tableErr.Message}
		}
	}
	glog.V(1).Infof("Iceberg: view commit authorization for %s failed: %v", viewName, err)
	return &icebergRequestError{http.StatusInternalServerError, "InternalServerError", "Failed to authorize commit: " + err.Error()}
}

// keepsLocation refuses a commit whose set-location would move an existing table.
func keepsLocation(base, updated table.Metadata) *icebergRequestError {
	if strings.TrimSuffix(updated.Location(), "/") != strings.TrimSuffix(base.Location(), "/") {
		return &icebergRequestError{http.StatusBadRequest, "BadRequestException", "a table's location cannot be changed"}
	}
	return nil
}
