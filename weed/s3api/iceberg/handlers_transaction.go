package iceberg

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// CommitTransactionRequest is sent to POST /v1/transactions/commit.
type CommitTransactionRequest struct {
	TableChanges []tableChangeRequest `json:"table-changes"`
}

type tableChangeRequest struct {
	Identifier   *TableIdentifier  `json:"identifier"`
	Requirements json.RawMessage   `json:"requirements"`
	Updates      []json.RawMessage `json:"updates"`
}

// preparedTableCommit holds the per-table work resolved during validation so
// pointer flips (and their rollback) can run after every table is validated.
type preparedTableCommit struct {
	namespace        []string
	tableName        string
	tableUUID        uuid.UUID
	versionToken     string
	recordPath       string
	metadataBucket   string
	metadataPath     string
	location         string
	metadataFileName string
	metadataBytes    []byte
	metadataVersion  int
	newMetadataLoc   string
	stageToken       string

	// prior table state captured before the flip, so a rollback can revert
	// every field handleUpdateTable would have mutated (not just the location).
	prevMetadataLoc     string
	prevMetadataVersion int
	prevMetadata        *s3tables.TableMetadata
	flippedVersionToken string
}

// maxTransactionTables bounds the tables of one transaction.
const maxTransactionTables = 1000

// maxPreparedBytes bounds the metadata one transaction holds between validation
// and commit: room for two tables of the largest size. Tests lower it.
var maxPreparedBytes = 4 * maxMetadataFileSize

// heldBytes is the state of the table, new and prior, that pc keeps.
func (pc *preparedTableCommit) heldBytes() int {
	held := len(pc.metadataBytes) + len(pc.newMetadataLoc) + len(pc.prevMetadataLoc)
	if prev := pc.prevMetadata; prev != nil {
		held += len(prev.FullMetadata)
		if prev.Iceberg != nil {
			held += len(prev.Iceberg.TableUUID)
		}
	}
	return held
}

// checkTableChanges validates the tables a transaction names. A table can take
// part once: its second change would build on the version the first replaces.
func checkTableChanges(changes []tableChangeRequest) error {
	if len(changes) > maxTransactionTables {
		return fmt.Errorf("a transaction can change at most %d tables", maxTransactionTables)
	}
	named := make(map[string]bool, len(changes))
	for _, change := range changes {
		if change.Identifier == nil || len(change.Identifier.Namespace) == 0 || change.Identifier.Name == "" {
			return errors.New("Each table change requires identifier namespace and name")
		}
		// ["a","b"] and ["a.b"] are one namespace
		name := fullName(change.Identifier.Namespace, change.Identifier.Name)
		if named[name] {
			return fmt.Errorf("the transaction changes table %s more than once", name)
		}
		named[name] = true
	}
	return nil
}

// handleCommitTransaction commits changes to multiple tables in one request.
// Validation is atomic (all requirements evaluated before any write); pointer
// flips are best-effort with rollback, so this is not crash-atomic.
func (s *Server) handleCommitTransaction(w http.ResponseWriter, r *http.Request) {
	bucketName := getBucketFromPrefix(r)
	bucketARN := buildTableBucketARN(bucketName)
	identityName := s3_constants.GetIdentityNameFromContext(r)

	var req CommitTransactionRequest
	if err := decodeBody(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "BadRequestException", "Invalid request body: "+err.Error())
		return
	}
	if len(req.TableChanges) == 0 {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if err := checkTableChanges(req.TableChanges); err != nil {
		writeError(w, http.StatusBadRequest, "BadRequestException", err.Error())
		return
	}

	// Phase 1: resolve, load, and validate every table; build new metadata bytes.
	prepared := make([]preparedTableCommit, 0, len(req.TableChanges))
	heldBytes := 0
	for _, change := range req.TableChanges {
		pc, reqErr := s.prepareTableCommit(r.Context(), bucketName, bucketARN, identityName, change)
		if reqErr != nil {
			writeError(w, reqErr.status, reqErr.errType, reqErr.message)
			return
		}
		if heldBytes += pc.heldBytes(); heldBytes > maxPreparedBytes {
			writeError(w, http.StatusBadRequest, "BadRequestException",
				fmt.Sprintf("the metadata of the transaction's tables, before and after, is over %d bytes; commit fewer tables at a time", maxPreparedBytes))
			return
		}
		prepared = append(prepared, *pc)
	}

	// Phase 2: write each new metadata.json object. Staging is exclusive for the
	// same reason a single-table commit stages exclusively: a transaction racing
	// another writer on one of its tables would otherwise overwrite that
	// writer's metadata, and the pointer flip below decides who won.
	for i := range prepared {
		pc := &prepared[i]
		fileName, location, token, err := s.stageOwnedMetadata(r.Context(), pc.metadataBucket, pc.metadataPath, pc.location, pc.metadataFileName, pc.metadataBytes)
		if err != nil {
			// No pointer flipped yet, so every file staged so far is safe to delete.
			s.cleanupPreparedMetadata(r.Context(), prepared[:i], nil)
			writeError(w, http.StatusInternalServerError, "InternalServerError", "Failed to save metadata file: "+err.Error())
			return
		}
		pc.metadataFileName = fileName
		pc.newMetadataLoc = location
		pc.stageToken = token
	}

	// Phase 3: flip each table's pointer xattr; on failure roll back prior flips.
	// A client that leaves in between must not stop it half way, and a deadline
	// that ends a flip must not stop the rollback.
	ctx := context.WithoutCancel(r.Context())
	// The rollback is for who was allowed to begin, also if that changes in between.
	ctx = s3_constants.SetIdentityInContext(ctx, s3_constants.GetIdentityFromContext(r))
	for i := range prepared {
		pc := &prepared[i]
		flipCtx, cancel := s3tables.WriteContext(r.Context())
		err := s.flipTablePointer(flipCtx, bucketARN, identityName, pc)
		cancel()
		if err != nil {
			rolledBack := s.rollbackTablePointers(ctx, bucketARN, identityName, prepared[:i])
			safe := cleanupSafeMetadata(prepared, i, rolledBack)
			// After any other failure this flip may have landed.
			safe[i] = registrationRefused(err)
			s.cleanupPreparedMetadata(ctx, prepared, safe)
			// 409 would have the client apply a change a table kept once more.
			for _, restored := range rolledBack {
				if !restored {
					writeError(w, http.StatusInternalServerError, "CommitStateUnknownException",
						"the transaction failed after some of its tables were committed, and not all of them could be rolled back: "+err.Error())
					return
				}
			}
			if !safe[i] {
				writeError(w, http.StatusInternalServerError, "CommitStateUnknownException",
					fmt.Sprintf("the transaction failed and table %s may have been committed: %v", fullName(pc.namespace, pc.tableName), err))
				return
			}
			if isS3TablesConflict(err) {
				writeError(w, http.StatusConflict, "CommitFailedException", commitConflictMessage(err))
				return
			}
			logManagerError("CommitTransaction UpdateTable", err)
			writeManagerError(w, err)
			return
		}
	}
	for i := range prepared {
		tableMetadataCache.forget(bucketName, prepared[i].prevMetadataLoc)
	}

	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) prepareTableCommit(ctx context.Context, bucketName, bucketARN, identityName string, change tableChangeRequest) (*preparedTableCommit, *icebergRequestError) {
	namespace := []string(change.Identifier.Namespace)
	tableName := change.Identifier.Name

	getReq := &s3tables.GetTableRequest{TableBucketARN: bucketARN, Namespace: namespace, Name: tableName}
	var getResp s3tables.GetTableResponse
	err := s.filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		mgrClient := s3tables.NewManagerClient(client)
		return s.tablesManager.Execute(ctx, mgrClient, "GetTable", getReq, &getResp, identityName)
	})
	if err != nil {
		if isS3TablesNotFound(err) {
			return nil, &icebergRequestError{http.StatusNotFound, "NoSuchTableException", "Table does not exist: " + fullName(namespace, tableName)}
		}
		glog.V(1).Infof("Iceberg: CommitTransaction GetTable error: %v", err)
		return nil, &icebergRequestError{http.StatusInternalServerError, "InternalServerError", err.Error()}
	}
	location := s3tables.TableLocation(getResp, bucketName, namespace, tableName)
	if reqErr := s.authorizeCommit(ctx, bucketARN, namespace, tableName, location, identityName); reqErr != nil {
		return nil, reqErr
	}
	if reqErr := refuseCatalogOnlyCommit(getResp, tableName); reqErr != nil {
		return nil, reqErr
	}
	requirements, updates, statisticsUpdates, reqErr := parseTableChange(change)
	if reqErr != nil {
		return nil, reqErr
	}

	locBucket, locPath, locErr := parseS3Location(location)
	if locErr != nil {
		return nil, &icebergRequestError{http.StatusInternalServerError, "InternalServerError", "Invalid table location: " + locErr.Error()}
	}
	if err := confineMetadataLocation(locBucket, locPath, bucketName); err != nil {
		return nil, &icebergRequestError{http.StatusBadRequest, "BadRequestException", err.Error()}
	}
	tableUUID := uuid.Nil
	if getResp.Metadata != nil && getResp.Metadata.Iceberg != nil && getResp.Metadata.Iceberg.TableUUID != "" {
		if parsed, parseErr := uuid.Parse(getResp.Metadata.Iceberg.TableUUID); parseErr == nil {
			tableUUID = parsed
		}
	}

	currentBytes, err := s.currentMetadataBytes(ctx, getResp, bucketName)
	if err != nil {
		glog.Errorf("Iceberg: CommitTransaction load current metadata for %s: %v", tableName, err)
		return nil, &icebergRequestError{http.StatusInternalServerError, "InternalServerError", "Failed to load current metadata"}
	}
	var currentMetadata table.Metadata
	if len(currentBytes) > 0 {
		cached, parseErr := tableMetadataCache.parse(bucketName, getResp.MetadataLocation, currentBytes)
		if parseErr != nil {
			return nil, &icebergRequestError{http.StatusInternalServerError, "InternalServerError", "Failed to parse current metadata"}
		}
		currentMetadata = cached.parsed
		if tableUUID == uuid.Nil {
			tableUUID = currentMetadata.TableUUID()
		}
	}
	if tableUUID == uuid.Nil {
		tableUUID = legacyTableUUID(location)
	}
	if currentMetadata == nil {
		currentMetadata, err = newTableMetadata(tableUUID, location, legacyTableSchema(getResp), nil, nil, nil)
		if err != nil {
			glog.Errorf("Iceberg: CommitTransaction placeholder metadata for %s: %v", tableName, err)
			return nil, &icebergRequestError{http.StatusInternalServerError, "InternalServerError", "Failed to build current metadata"}
		}
	}
	// the stored UUID follows the metadata the transaction builds on, not a
	// record's that disagrees with it
	if u := currentMetadata.TableUUID(); u != uuid.Nil {
		tableUUID = u
	}

	for _, requirement := range requirements {
		if err := requirement.Validate(currentMetadata); err != nil {
			return nil, &icebergRequestError{http.StatusConflict, "CommitFailedException", requirementFailedMessage(err)}
		}
	}

	builder, err := table.MetadataBuilderFromBase(currentMetadata, getResp.MetadataLocation)
	if err != nil {
		return nil, &icebergRequestError{http.StatusInternalServerError, "InternalServerError", "Failed to create metadata builder: " + err.Error()}
	}
	for _, update := range updates {
		if err := update.Apply(builder); err != nil {
			return nil, &icebergRequestError{http.StatusBadRequest, "BadRequestException", "Failed to apply update: " + err.Error()}
		}
	}
	newMetadata, err := builder.Build()
	if err != nil {
		return nil, &icebergRequestError{http.StatusBadRequest, "BadRequestException", "Failed to build new metadata: " + err.Error()}
	}
	if reqErr := keepsLocation(currentMetadata, newMetadata); reqErr != nil {
		return nil, reqErr
	}

	metadataVersion := getResp.MetadataVersion + 1
	metadataFileName := fmt.Sprintf("v%d.metadata.json", metadataVersion)

	metadataBytes, err := json.Marshal(newMetadata)
	if err != nil {
		return nil, &icebergRequestError{http.StatusInternalServerError, "InternalServerError", "Failed to serialize metadata: " + err.Error()}
	}
	metadataBytes, err = applyStatisticsUpdates(metadataBytes, statisticsUpdates)
	if err != nil {
		return nil, &icebergRequestError{http.StatusBadRequest, "BadRequestException", "Failed to apply statistics updates: " + err.Error()}
	}
	metadataBytes = refreshDefaultNameMapping(metadataBytes, newMetadata)
	metadataBytes = ensureMetadataSpecCompliance(metadataBytes)
	if err := s3tables.CheckMetadataNesting(metadataBytes); err != nil {
		return nil, &icebergRequestError{http.StatusBadRequest, "BadRequestException", err.Error()}
	}

	metadataBucket, metadataPath, err := parseS3Location(location)
	if err != nil {
		return nil, &icebergRequestError{http.StatusInternalServerError, "InternalServerError", "Invalid table location: " + err.Error()}
	}
	if err := confineMetadataLocation(metadataBucket, metadataPath, bucketName); err != nil {
		return nil, &icebergRequestError{http.StatusBadRequest, "BadRequestException", err.Error()}
	}

	prevMetadata := cloneTableMetadata(getResp.Metadata)
	if len(currentBytes) > 0 && (getResp.Metadata == nil || len(getResp.Metadata.FullMetadata) == 0) {
		// UpdateTable keeps the FullMetadata a flip stored when a restore sends
		// none, so a record that held only a location gets back what loads
		// served from its file rather than the transaction it is rolling back.
		prevMetadata = cloneTableMetadata(&s3tables.TableMetadata{
			Iceberg:      &s3tables.IcebergMetadata{TableUUID: tableUUID.String()},
			FullMetadata: currentBytes,
		})
	}

	return &preparedTableCommit{
		namespace:           namespace,
		tableName:           tableName,
		tableUUID:           tableUUID,
		versionToken:        getResp.VersionToken,
		recordPath:          s3tables.GetTablePath(bucketName, flattenNamespacePath(namespace), tableName),
		metadataBucket:      metadataBucket,
		metadataPath:        metadataPath,
		location:            location,
		metadataFileName:    metadataFileName,
		metadataBytes:       metadataBytes,
		metadataVersion:     metadataVersion,
		prevMetadataLoc:     getResp.MetadataLocation,
		prevMetadataVersion: getResp.MetadataVersion,
		prevMetadata:        prevMetadata,
	}, nil
}

// cloneTableMetadata deep-copies the prior table metadata so a later rollback
// restores the exact pre-transaction bytes without aliasing the get response.
// It leaves out the record's schema, which UpdateTable does not apply.
func cloneTableMetadata(m *s3tables.TableMetadata) *s3tables.TableMetadata {
	if m == nil {
		return nil
	}
	clone := &s3tables.TableMetadata{}
	if m.Iceberg != nil {
		clone.Iceberg = &s3tables.IcebergMetadata{TableUUID: m.Iceberg.TableUUID}
	}
	if len(m.FullMetadata) > 0 {
		clone.FullMetadata = append(json.RawMessage(nil), m.FullMetadata...)
	}
	return clone
}

func parseTableChange(change tableChangeRequest) (table.Requirements, table.Updates, []statisticsUpdate, *icebergRequestError) {
	var requirements table.Requirements
	if len(change.Requirements) > 0 {
		normalized, err := normalizeRequirements(change.Requirements)
		if err != nil {
			return nil, nil, nil, &icebergRequestError{http.StatusBadRequest, "BadRequestException", "Invalid requirements: " + err.Error()}
		}
		if err := json.Unmarshal(normalized, &requirements); err != nil {
			return nil, nil, nil, &icebergRequestError{http.StatusBadRequest, "BadRequestException", "Invalid requirements: " + err.Error()}
		}
	}
	var updates table.Updates
	var statisticsUpdates []statisticsUpdate
	if len(change.Updates) > 0 {
		var err error
		updates, statisticsUpdates, err = parseCommitUpdates(change.Updates)
		if err != nil {
			return nil, nil, nil, &icebergRequestError{http.StatusBadRequest, "BadRequestException", "Invalid updates: " + err.Error()}
		}
	}
	return requirements, updates, statisticsUpdates, nil
}

func (s *Server) flipTablePointer(ctx context.Context, bucketARN, identityName string, pc *preparedTableCommit) error {
	updateReq := &s3tables.UpdateTableRequest{
		TableBucketARN: bucketARN,
		Namespace:      pc.namespace,
		Name:           pc.tableName,
		VersionToken:   pc.versionToken,
		Metadata: &s3tables.TableMetadata{
			Iceberg:      &s3tables.IcebergMetadata{TableUUID: pc.tableUUID.String()},
			FullMetadata: pc.metadataBytes,
		},
		MetadataVersion:  pc.metadataVersion,
		MetadataLocation: pc.newMetadataLoc,
	}
	fitUpdateTableRequest(updateReq)
	var updateResp s3tables.UpdateTableResponse
	err := s.filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		mgrClient := s3tables.NewManagerClient(client)
		return s.tablesManager.Execute(ctx, mgrClient, "UpdateTable", updateReq, &updateResp, identityName)
	})
	if err == nil {
		pc.flippedVersionToken = updateResp.VersionToken
		return nil
	}
	if !registrationRefused(err) {
		// The flip may have landed: no other request names this file.
		readCtx, cancel := s3tables.WriteContext(context.WithoutCancel(ctx))
		defer cancel()
		bucketName, _ := s3tables.ParseBucketNameFromARN(bucketARN)
		if current, readErr := s.getTable(readCtx, bucketName, pc.namespace, pc.tableName, identityName); readErr == nil && current.MetadataLocation == pc.newMetadataLoc {
			// Without the token the table is not rolled back, which would
			// undo what another request has changed since.
			if recordAsSent(current, updateReq) {
				pc.flippedVersionToken = current.VersionToken
			}
			return nil
		}
	}
	return err
}

// recordAsSent reports whether the record holds all that the update sent, the
// stored copy of the metadata included.
func recordAsSent(record s3tables.GetTableResponse, sent *s3tables.UpdateTableRequest) bool {
	if record.MetadataLocation != sent.MetadataLocation || record.MetadataVersion != sent.MetadataVersion ||
		record.Metadata == nil || record.Metadata.Iceberg == nil || record.Metadata.Iceberg.TableUUID != sent.Metadata.Iceberg.TableUUID {
		return false
	}
	stored, storedErr := json.Marshal(record.Metadata.FullMetadata)
	want, wantErr := json.Marshal(sent.Metadata.FullMetadata)
	return storedErr == nil && wantErr == nil && bytes.Equal(stored, want)
}

// rollbackTablePointers restores already-flipped tables to their full prior
// state. handleUpdateTable applies partial field updates, so the restore must
// re-send every field the flip changed (location, version, and full metadata),
// not just the location. Best-effort: a failed rollback is logged, not surfaced.
// The returned slice flags, per flipped table, whether the restore succeeded so
// the caller can avoid deleting metadata a still-flipped pointer references.
func (s *Server) rollbackTablePointers(ctx context.Context, bucketARN, identityName string, flipped []preparedTableCommit) []bool {
	// A session that ends during the transaction must not leave half of it.
	ctx = s3tables.WithCallerSession(ctx, nil)
	restored := make([]bool, len(flipped))
	for i := range flipped {
		pc := &flipped[i]
		// An update cannot clear a metadata location, so such a table keeps
		// the transaction's metadata and file.
		if pc.prevMetadataLoc == "" {
			glog.Errorf("Iceberg: CommitTransaction cannot roll back %s: it had no metadata location before the transaction", pc.tableName)
			continue
		}
		if pc.flippedVersionToken == "" {
			glog.Errorf("Iceberg: CommitTransaction does not roll back %s: another request has changed it since", pc.tableName)
			continue
		}
		updateReq := buildTableRestoreRequest(bucketARN, pc)
		fitUpdateTableRequest(updateReq)
		writeCtx, cancel := s3tables.WriteContext(ctx)
		err := s.filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
			mgrClient := s3tables.NewManagerClient(client)
			return s.tablesManager.Execute(writeCtx, mgrClient, "UpdateTable", updateReq, nil, identityName)
		})
		cancel()
		if err != nil {
			glog.Errorf("Iceberg: CommitTransaction rollback of %s failed: %v", pc.tableName, err)
			continue
		}
		restored[i] = true
	}
	return restored
}

// buildTableRestoreRequest reconstructs the UpdateTableRequest that reverts a
// flipped table to its captured prior state. Every field handleUpdateTable
// would have mutated on the flip is re-supplied here so the partial update
// fully restores it (ModifiedAt and VersionToken are always regenerated by the
// handler and cannot be pinned back).
func buildTableRestoreRequest(bucketARN string, pc *preparedTableCommit) *s3tables.UpdateTableRequest {
	return &s3tables.UpdateTableRequest{
		TableBucketARN:   bucketARN,
		Namespace:        pc.namespace,
		Name:             pc.tableName,
		Metadata:         cloneTableMetadata(pc.prevMetadata),
		MetadataVersion:  pc.prevMetadataVersion,
		MetadataLocation: pc.prevMetadataLoc,
		VersionToken:     pc.flippedVersionToken,
	}
}

// cleanupSafeMetadata reports, per prepared table, whether deleting its newly
// written metadata file is safe after a flip failed at failedIndex. A file is
// safe to delete only when its table's pointer no longer references it: tables
// at or past failedIndex were not flipped, and earlier tables are safe only
// if their rollback succeeded. A table whose rollback failed still points at the
// new metadata, so deleting it would strand the pointer on a missing file.
func cleanupSafeMetadata(prepared []preparedTableCommit, failedIndex int, rolledBack []bool) []bool {
	safe := make([]bool, len(prepared))
	for i := range prepared {
		switch {
		case i >= failedIndex:
			safe[i] = true
		case i < len(rolledBack):
			safe[i] = rolledBack[i]
		}
	}
	return safe
}

// cleanupPreparedMetadata discards the file this request staged for each
// prepared table flagged safe; the others are left in place because the
// table's pointer may reference them.
func (s *Server) cleanupPreparedMetadata(ctx context.Context, prepared []preparedTableCommit, safe []bool) {
	for i := range prepared {
		pc := &prepared[i]
		if i < len(safe) && !safe[i] {
			glog.Errorf("Iceberg: CommitTransaction keeping metadata %s; %s may still reference it", pc.newMetadataLoc, pc.tableName)
			continue
		}
		s.discardStagedMetadata(ctx, pc.recordPath, pc.metadataBucket, pc.metadataPath, pc.metadataFileName, pc.newMetadataLoc, pc.stageToken)
	}
}

// refuseCatalogOnlyCommit refuses an Iceberg commit to a catalog-only table:
// its record's location is the dataset root its own client owns.
func refuseCatalogOnlyCommit(getResp s3tables.GetTableResponse, tableName string) *icebergRequestError {
	if !s3tables.IsCatalogOnlyFormat(getResp.Format) {
		return nil
	}
	return &icebergRequestError{http.StatusBadRequest, "BadRequestException", fmt.Sprintf("table %s is a %s table, not an Iceberg table", tableName, getResp.Format)}
}
