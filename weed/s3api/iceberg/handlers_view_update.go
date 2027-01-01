package iceberg

import (
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/apache/iceberg-go/view"
	"github.com/google/uuid"
	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// handleUpdateView applies requirements and updates to a view, writes a new
// metadata.json, and flips the stored pointer. Mirrors the table commit flow.
func (s *Server) handleUpdateView(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	namespace := parseNamespace(vars["namespace"])
	viewName := vars["view"]
	if len(namespace) == 0 || viewName == "" {
		writeError(w, http.StatusBadRequest, "BadRequestException", "Namespace and view name are required")
		return
	}

	var req UpdateViewRequest
	if err := decodeBody(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "BadRequestException", "Invalid request body: "+err.Error())
		return
	}

	bucketName := getBucketFromPrefix(r)
	bucketARN := buildTableBucketARN(bucketName)
	identityName := s3_constants.GetIdentityNameFromContext(r)

	var updates view.Updates
	const maxCommitAttempts = 3
	for attempt := 1; attempt <= maxCommitAttempts; attempt++ {
		getResp, err := s.getView(r, namespace, viewName)
		if err != nil {
			if isViewNotFound(err) {
				writeError(w, http.StatusNotFound, "NoSuchViewException", "View does not exist: "+fullName(namespace, viewName))
				return
			}
			glog.V(1).Infof("Iceberg: UpdateView GetView error: %v", err)
			writeManagerError(w, err)
			return
		}
		location := s3tables.TableLocation(s3tables.GetTableResponse{MetadataLocation: getResp.MetadataLocation, WarehouseLocation: getResp.WarehouseLocation}, bucketName, namespace, viewName)
		if reqErr := s.authorizeViewCommit(r.Context(), bucketARN, namespace, viewName, location, identityName); reqErr != nil {
			writeError(w, reqErr.status, reqErr.errType, reqErr.message)
			return
		}
		if len(req.Updates) > 0 && updates == nil {
			if err := json.Unmarshal(req.Updates, &updates); err != nil {
				writeError(w, http.StatusBadRequest, "BadRequestException", "Invalid request body: "+err.Error())
				return
			}
			counts := updateCounts{}
			for _, update := range updates {
				if err := counts.add(update.Action()); err != nil {
					writeError(w, http.StatusBadRequest, "BadRequestException", "Invalid request body: "+err.Error())
					return
				}
			}
		}
		if len(req.Requirements) > maxCommitUpdates {
			writeError(w, http.StatusBadRequest, "BadRequestException", "Invalid request body: "+errTooManyUpdates.Error())
			return
		}
		if getResp.Metadata == nil || len(getResp.Metadata.FullMetadata) == 0 {
			writeError(w, http.StatusInternalServerError, "InternalServerError", "view has no metadata")
			return
		}

		currentMetadata, err := s3tables.ParseViewMetadata(getResp.Metadata.FullMetadata)
		if err != nil {
			writeError(w, http.StatusInternalServerError, "InternalServerError", "Failed to parse current view metadata: "+err.Error())
			return
		}

		for _, requirement := range req.Requirements {
			if err := requirement.Validate(currentMetadata); err != nil {
				writeError(w, http.StatusConflict, "CommitFailedException", requirementFailedMessage(err))
				return
			}
		}

		builder, err := view.MetadataBuilderFromBase(currentMetadata)
		if err != nil {
			writeError(w, http.StatusInternalServerError, "InternalServerError", "Failed to create view metadata builder: "+err.Error())
			return
		}
		for _, update := range updates {
			if err := update.Apply(builder); err != nil {
				writeError(w, http.StatusBadRequest, "BadRequestException", "Failed to apply update: "+err.Error())
				return
			}
		}
		// The catalog places a view, as in its create.
		builder.SetLoc(location)
		newMetadata, err := builder.Build()
		if err != nil {
			writeError(w, http.StatusBadRequest, "BadRequestException", "Failed to build new view metadata: "+err.Error())
			return
		}

		metadataVersion := getResp.MetadataVersion + 1
		metadataFileName := fmt.Sprintf("v%d.metadata.json", metadataVersion)

		metadataBytes, err := json.Marshal(newMetadata)
		if err != nil {
			writeError(w, http.StatusInternalServerError, "InternalServerError", "Failed to serialize view metadata: "+err.Error())
			return
		}
		if err := s3tables.CheckMetadataNesting(metadataBytes); err != nil {
			writeError(w, http.StatusBadRequest, "BadRequestException", err.Error())
			return
		}

		metadataBucket, metadataPath, err := parseS3Location(location)
		if err != nil {
			writeError(w, http.StatusInternalServerError, "InternalServerError", "Invalid view location: "+err.Error())
			return
		}
		if err := confineMetadataLocation(metadataBucket, metadataPath, bucketName); err != nil {
			writeError(w, http.StatusBadRequest, "BadRequestException", err.Error())
			return
		}
		metadataFileName, newMetadataLocation, stageToken, err := s.stageOwnedMetadata(r.Context(), metadataBucket, metadataPath, location, metadataFileName, metadataBytes)
		if err != nil {
			writeError(w, http.StatusInternalServerError, "InternalServerError", "Failed to save view metadata file: "+err.Error())
			return
		}

		tableUUID := newMetadata.ViewUUID()
		if tableUUID == uuid.Nil {
			tableUUID = currentMetadata.ViewUUID()
		}
		r = vendingFor(r, bucketName, namespace, viewName, getResp.CreatedAt, "")
		updateReq := &s3tables.UpdateViewRequest{
			TableBucketARN: bucketARN,
			Namespace:      namespace,
			Name:           viewName,
			VersionToken:   getResp.VersionToken,
			Metadata: &s3tables.TableMetadata{
				Iceberg:      &s3tables.IcebergMetadata{TableUUID: tableUUID.String()},
				FullMetadata: metadataBytes,
			},
			MetadataVersion:  metadataVersion,
			MetadataLocation: newMetadataLocation,
		}
		err = s.filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
			mgrClient := s3tables.NewManagerClient(client)
			return s.tablesManager.Execute(r.Context(), mgrClient, "UpdateView", updateReq, nil, identityName)
		})
		if err == nil {
			config, _ := s.buildFileIOConfig(r, location, s.dataAccess(r, bucketName, namespace, viewName, location, func() bool { return true }))
			writeLoadResult(w, http.StatusOK, ViewResponse{
				MetadataLocation: newMetadataLocation,
				Metadata:         newMetadata,
				Config:           config,
			})
			return
		}

		if registrationRefused(err) {
			s.discardStagedMetadata(r.Context(), s3tables.GetTablePath(bucketName, flattenNamespacePath(namespace), viewName), metadataBucket, metadataPath, metadataFileName, newMetadataLocation, stageToken)
		}
		if isS3TablesConflict(err) {
			if attempt < maxCommitAttempts {
				glog.V(1).Infof("Iceberg: UpdateView conflict for %s (attempt %d/%d), retrying", viewName, attempt, maxCommitAttempts)
				sleepBeforeCommitRetry(attempt)
				continue
			}
			writeError(w, http.StatusConflict, "CommitFailedException", "Version token mismatch")
			return
		}

		glog.Errorf("Iceberg: UpdateView error: %v", err)
		writeError(w, http.StatusInternalServerError, "InternalServerError", "Failed to commit view update: "+err.Error())
		return
	}
}
