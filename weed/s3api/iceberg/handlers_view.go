package iceberg

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"path"
	"strings"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/view"
	"github.com/google/uuid"
	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// handleListViews lists views in a namespace.
func (s *Server) handleListViews(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	namespace := parseNamespace(vars["namespace"])
	if len(namespace) == 0 {
		writeError(w, http.StatusBadRequest, "BadRequestException", "Namespace is required")
		return
	}

	bucketName := getBucketFromPrefix(r)
	bucketARN := buildTableBucketARN(bucketName)
	identityName := s3_constants.GetIdentityNameFromContext(r)

	pageToken, pageSize, err := parsePagination(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "BadRequestException", err.Error())
		return
	}

	listReq := &s3tables.ListViewsRequest{
		TableBucketARN:    bucketARN,
		Namespace:         namespace,
		ContinuationToken: pageToken,
		MaxViews:          pageSize,
	}
	var listResp s3tables.ListViewsResponse
	err = s.filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		mgrClient := s3tables.NewManagerClient(client)
		return s.tablesManager.Execute(r.Context(), mgrClient, "ListViews", listReq, &listResp, identityName)
	})
	if err != nil {
		if strings.Contains(err.Error(), "not found") {
			writeError(w, http.StatusNotFound, "NoSuchNamespaceException", "Namespace does not exist: "+flattenNamespacePath(namespace))
			return
		}
		glog.V(1).Infof("Iceberg: ListViews error: %v", err)
		writeManagerError(w, err)
		return
	}

	if len(listResp.Views) == 0 && s.refuseMissingNamespace(w, r, bucketName, namespace) {
		return
	}

	identifiers := make([]TableIdentifier, 0, len(listResp.Views))
	for _, v := range listResp.Views {
		identifiers = append(identifiers, TableIdentifier{Namespace: namespace, Name: v.Name})
	}
	writeJSON(w, http.StatusOK, ListViewsResponse{
		NextPageToken: listResp.ContinuationToken,
		Identifiers:   identifiers,
	})
}

// handleCreateView creates a new view and writes its v1 metadata.json.
func (s *Server) handleCreateView(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	namespace := parseNamespace(vars["namespace"])
	if len(namespace) == 0 {
		writeError(w, http.StatusBadRequest, "BadRequestException", "Namespace is required")
		return
	}

	body, err := readBody(w, r)
	// As for tables, only the name is decoded until the caller is authorized.
	var req CreateViewRequest
	if err == nil {
		err = decodeJSON(body, &struct {
			Name *string `json:"name"`
		}{&req.Name})
	}
	if err != nil {
		writeError(w, http.StatusBadRequest, "BadRequestException", "Invalid request body: "+err.Error())
		return
	}
	if req.Name == "" {
		writeError(w, http.StatusBadRequest, "BadRequestException", "view name is required")
		return
	}

	bucketName := getBucketFromPrefix(r)
	bucketARN := buildTableBucketARN(bucketName)
	identityName := s3_constants.GetIdentityNameFromContext(r)

	viewPath := path.Join(flattenNamespacePath(namespace), req.Name+"-"+uuid.NewString())
	// a view holds only metadata files, so a client-named location is not used
	location := placeNewEntry(bucketName, viewPath)

	metadataBucket, metadataPath, err := parseS3Location(location)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "InternalServerError", "Invalid view location: "+err.Error())
		return
	}
	if metadataBucket != bucketName {
		writeError(w, http.StatusBadRequest, "BadRequestException", "view location must be within bucket "+bucketName)
		return
	}
	if !isValidTablePath(metadataPath) {
		writeError(w, http.StatusBadRequest, "BadRequestException", "invalid view location path")
		return
	}

	metadataFileName := "v1.metadata.json"
	metadataLocation := fmt.Sprintf("%s/metadata/%s", location, metadataFileName)

	// Authoritative existence check before touching storage, so we never
	// overwrite the persisted metadata of an existing view.
	if _, existsErr := s.getView(r, namespace, req.Name); existsErr == nil {
		writeViewAlreadyExists(w, namespace, req.Name)
		return
	} else if !isViewNotFound(existsErr) {
		glog.V(1).Infof("Iceberg: CreateView existence check failed for %s.%s: %v", flattenNamespacePath(namespace), req.Name, existsErr)
		writeManagerError(w, existsErr)
		return
	}

	writeCreateError := func(err error) {
		var viewErr *s3tables.S3TablesError
		if isViewAlreadyExists(err) {
			message := err.Error()
			if errors.As(err, &viewErr) {
				switch {
				case strings.HasPrefix(viewErr.Message, "a table named "):
					message = "Table with same name already exists: " + fullName(namespace, req.Name)
				case strings.HasPrefix(viewErr.Message, "view "):
					message = "View already exists: " + fullName(namespace, req.Name)
				}
			}
			writeError(w, http.StatusConflict, "AlreadyExistsException", message)
			return
		}
		if errors.As(err, &viewErr) && viewErr.Type == s3tables.ErrCodeNoSuchNamespace {
			writeError(w, http.StatusNotFound, "NoSuchNamespaceException", "Namespace does not exist: "+flattenNamespacePath(namespace))
			return
		}
		glog.V(1).Infof("Iceberg: CreateView error: %v", err)
		writeManagerError(w, err)
	}

	createReq := &s3tables.CreateViewRequest{
		TableBucketARN:   bucketARN,
		Namespace:        namespace,
		Name:             req.Name,
		MetadataLocation: metadataLocation,
		MetadataVersion:  1,
	}
	// Nothing is written for a caller who may not create the view.
	var namespaceCreatedAt time.Time
	if err := s.filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		var authErr error
		namespaceCreatedAt, authErr = s.tablesManager.AuthorizeCreateView(r.Context(), s3tables.NewManagerClient(client), createReq, identityName)
		return authErr
	}); err != nil {
		writeCreateError(err)
		return
	}

	if err := decodeJSON(body, &req); err != nil {
		writeError(w, http.StatusBadRequest, "BadRequestException", "Invalid request body: "+err.Error())
		return
	}
	if req.Schema == nil {
		writeError(w, http.StatusBadRequest, "BadRequestException", "view schema is required")
		return
	}
	if req.ViewVersion == nil {
		writeError(w, http.StatusBadRequest, "BadRequestException", "view-version is required")
		return
	}
	metadata, err := view.NewMetadata(req.ViewVersion, req.Schema, location, viewProperties(req.Properties))
	if err != nil {
		writeError(w, http.StatusBadRequest, "BadRequestException", "Failed to build view metadata: "+err.Error())
		return
	}
	metadataBytes, err := json.Marshal(metadata)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "InternalServerError", "Failed to serialize view metadata: "+err.Error())
		return
	}
	if err := s3tables.CheckMetadataNesting(metadataBytes); err != nil {
		writeError(w, http.StatusBadRequest, "BadRequestException", err.Error())
		return
	}
	createReq.Metadata = &s3tables.TableMetadata{
		Iceberg:      &s3tables.IcebergMetadata{TableUUID: metadata.ViewUUID().String()},
		FullMetadata: metadataBytes,
	}

	// As for tables, the file is written before the catalog names it, so a
	// registered view always has its metadata file.
	metadataFileName, metadataLocation, stageToken, err := s.stageOwnedMetadata(r.Context(), metadataBucket, metadataPath, location, metadataFileName, metadataBytes)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "InternalServerError", "Failed to save view metadata file: "+err.Error())
		return
	}
	createReq.MetadataLocation = metadataLocation
	discardStaged := func() {
		s.discardStagedMetadata(r.Context(), s3tables.GetTablePath(bucketName, flattenNamespacePath(namespace), req.Name), metadataBucket, metadataPath, metadataFileName, metadataLocation, stageToken)
		s.cleanupRefusedCreate(r.Context(), metadataBucket, metadataPath)
	}

	var createResp s3tables.CreateViewResponse
	err = s.filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		mgrClient := s3tables.NewManagerClient(client)
		createCtx := s3tables.WithNamespaceCreatedAt(s3tables.WithCatalogAssignedLocation(r.Context()), namespaceCreatedAt)
		return s.tablesManager.Execute(createCtx, mgrClient, "CreateView", createReq, &createResp, identityName)
	})
	if err != nil {
		// After any other failure a record may still name the file.
		if registrationRefused(err) {
			discardStaged()
		}
		writeCreateError(err)
		return
	}

	if createResp.MetadataLocation != metadataLocation {
		// Another create registered the name first.
		discardStaged()
		writeViewAlreadyExists(w, namespace, req.Name)
		return
	}
	r = vendingFor(r, bucketName, namespace, req.Name, createResp.CreatedAt, "")

	config, _ := s.buildFileIOConfig(r, location, s.dataAccess(r, bucketName, namespace, req.Name, location, func() bool {
		return s.mayUpdateView(r, bucketName, namespace, req.Name, location)
	}))
	writeLoadResult(w, http.StatusOK, ViewResponse{
		MetadataLocation: metadataLocation,
		Metadata:         metadata,
		Config:           config,
	})
}

// handleLoadView loads view metadata.
func (s *Server) handleLoadView(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	namespace := parseNamespace(vars["namespace"])
	viewName := vars["view"]
	if len(namespace) == 0 || viewName == "" {
		writeError(w, http.StatusBadRequest, "BadRequestException", "Namespace and view name are required")
		return
	}

	getResp, err := s.getView(r, namespace, viewName)
	if err != nil {
		if isViewNotFound(err) {
			writeError(w, http.StatusNotFound, "NoSuchViewException", "View does not exist: "+fullName(namespace, viewName))
			return
		}
		glog.V(1).Infof("Iceberg: LoadView error: %v", err)
		writeManagerError(w, err)
		return
	}

	result, err := s.buildViewResponse(r, getResp, getBucketFromPrefix(r), namespace, viewName)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "InternalServerError", err.Error())
		return
	}
	writeLoadResult(w, http.StatusOK, result)
}

// handleViewExists checks if a view exists.
func (s *Server) handleViewExists(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	namespace := parseNamespace(vars["namespace"])
	viewName := vars["view"]
	if len(namespace) == 0 || viewName == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if _, err := s.getView(r, namespace, viewName); err != nil {
		if isViewNotFound(err) {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		glog.V(1).Infof("Iceberg: ViewExists error: %v", err)
		writeManagerError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// handleDropView deletes a view.
func (s *Server) handleDropView(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	namespace := parseNamespace(vars["namespace"])
	viewName := vars["view"]
	if len(namespace) == 0 || viewName == "" {
		writeError(w, http.StatusBadRequest, "BadRequestException", "Namespace and view name are required")
		return
	}

	var storedMetadataLocation, storedVersionToken string
	var storedCreatedAt time.Time
	if getResp, err := s.getView(r, namespace, viewName); err == nil {
		storedMetadataLocation = getResp.MetadataLocation
		storedCreatedAt = getResp.CreatedAt
		storedVersionToken = getResp.VersionToken
	}

	err := s.dropView(r, namespace, viewName, storedVersionToken)
	if err != nil {
		if isViewNotFound(err) {
			writeError(w, http.StatusNotFound, "NoSuchViewException", "View does not exist: "+fullName(namespace, viewName))
			return
		}
		glog.V(1).Infof("Iceberg: DropView error: %v", err)
		writeManagerError(w, err)
		return
	}

	if storedMetadataLocation != "" {
		if viewLoc := tableLocationFromMetadataLocation(storedMetadataLocation); viewLoc != "" {
			if dataBucket, dataPath, parseErr := parseS3Location(viewLoc); parseErr == nil && dataBucket == getBucketFromPrefix(r) {
				holdsFiles := func(client filer_pb.SeaweedFilerClient, dir string) (bool, error) {
					return s3tables.ViewHoldsFiles(r.Context(), client, dir, storedCreatedAt)
				}
				if cleanupErr := s.cleanupStaleTableLocation(r.Context(), dataBucket, dataPath, holdsFiles); cleanupErr != nil {
					glog.V(1).Infof("Iceberg: failed to purge dropped view location s3://%s/%s: %v", dataBucket, dataPath, cleanupErr)
				}
			}
		}
	}

	w.WriteHeader(http.StatusNoContent)
}

// dropView removes a view registration from the catalog.
func (s *Server) dropView(r *http.Request, namespace []string, viewName, versionToken string) error {
	deleteReq := &s3tables.DeleteViewRequest{
		TableBucketARN: buildTableBucketARN(getBucketFromPrefix(r)),
		Namespace:      namespace,
		Name:           viewName,
		VersionToken:   versionToken,
	}
	identityName := s3_constants.GetIdentityNameFromContext(r)
	return s.filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		mgrClient := s3tables.NewManagerClient(client)
		return s.tablesManager.Execute(r.Context(), mgrClient, "DeleteView", deleteReq, nil, identityName)
	})
}

// getView fetches a view's stored metadata pointer from the catalog.
func (s *Server) getView(r *http.Request, namespace []string, viewName string) (s3tables.GetViewResponse, error) {
	getReq := &s3tables.GetViewRequest{
		TableBucketARN: buildTableBucketARN(getBucketFromPrefix(r)),
		Namespace:      namespace,
		Name:           viewName,
	}
	var getResp s3tables.GetViewResponse
	identityName := s3_constants.GetIdentityNameFromContext(r)
	err := s.filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		mgrClient := s3tables.NewManagerClient(client)
		return s.tablesManager.Execute(r.Context(), mgrClient, "GetView", getReq, &getResp, identityName)
	})
	return getResp, err
}

// buildViewResponse parses the stored view metadata into a ViewResponse.
func (s *Server) buildViewResponse(r *http.Request, getResp s3tables.GetViewResponse, bucketName string, namespace []string, viewName string) (ViewResponse, error) {
	if getResp.Metadata == nil || len(getResp.Metadata.FullMetadata) == 0 {
		return ViewResponse{}, fmt.Errorf("view %s has no metadata", viewName)
	}
	r = vendingFor(r, bucketName, namespace, viewName, getResp.CreatedAt, "")
	metadata, err := s3tables.ParseViewMetadata(getResp.Metadata.FullMetadata)
	if err != nil {
		return ViewResponse{}, fmt.Errorf("failed to parse view metadata: %w", err)
	}
	location := tableLocationFromMetadataLocation(getResp.MetadataLocation)
	config, _ := s.buildFileIOConfig(r, location, s.dataAccess(r, bucketName, namespace, viewName, location, func() bool {
		return s.mayUpdateView(r, bucketName, namespace, viewName, location)
	}))
	return ViewResponse{
		MetadataLocation: getResp.MetadataLocation,
		Metadata:         metadata,
		Config:           config,
	}, nil
}

// viewProperties returns a non-nil copy of props for view metadata construction.
func viewProperties(props iceberg.Properties) iceberg.Properties {
	out := make(iceberg.Properties, len(props))
	for k, v := range props {
		out[k] = v
	}
	return out
}

func isViewNotFound(err error) bool {
	if err == nil {
		return false
	}
	var viewErr *s3tables.S3TablesError
	if errors.As(err, &viewErr) {
		if viewErr.Type == s3tables.ErrCodeNoSuchView || viewErr.Type == s3tables.ErrCodeNoSuchNamespace {
			return true
		}
	}
	return strings.Contains(strings.ToLower(err.Error()), "not found")
}

// writeViewAlreadyExists answers with the REST spec's 409, as table creates do.
func writeViewAlreadyExists(w http.ResponseWriter, namespace []string, viewName string) {
	writeError(w, http.StatusConflict, "AlreadyExistsException", fmt.Sprintf("View already exists: %s.%s", strings.Join(namespace, "."), viewName))
}

func isViewAlreadyExists(err error) bool {
	if err == nil {
		return false
	}
	var viewErr *s3tables.S3TablesError
	if errors.As(err, &viewErr) && viewErr.Type == s3tables.ErrCodeViewAlreadyExists {
		return true
	}
	return strings.Contains(strings.ToLower(err.Error()), "already exists")
}

// handleRenameView moves a view's catalog pointer to a new namespace/name,
// the view counterpart of POST /v1/{prefix}/tables/rename.
func (s *Server) handleRenameView(w http.ResponseWriter, r *http.Request) {
	var req RenameTableRequest
	if err := decodeBody(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "BadRequestException", "Invalid request body")
		return
	}

	source := parseNamespace(encodeNamespace(req.Source.Namespace))
	dest := parseNamespace(encodeNamespace(req.Destination.Namespace))
	if len(source) == 0 || req.Source.Name == "" || len(dest) == 0 || req.Destination.Name == "" {
		writeError(w, http.StatusBadRequest, "BadRequestException", "source and destination namespace and name are required")
		return
	}

	bucketName := getBucketFromPrefix(r)
	identityName := s3_constants.GetIdentityNameFromContext(r)

	renameReq := &s3tables.RenameTableRequest{
		TableBucketARN:  buildTableBucketARN(bucketName),
		SourceNamespace: source,
		SourceName:      req.Source.Name,
		DestNamespace:   dest,
		DestName:        req.Destination.Name,
	}

	err := s.filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		mgrClient := s3tables.NewManagerClient(client)
		return s.tablesManager.Execute(r.Context(), mgrClient, "RenameView", renameReq, nil, identityName)
	})

	if err != nil {
		var viewErr *s3tables.S3TablesError
		if errors.As(err, &viewErr) {
			switch viewErr.Type {
			case s3tables.ErrCodeNoSuchView:
				writeError(w, http.StatusNotFound, "NoSuchViewException", "View does not exist: "+fullName(source, req.Source.Name))
				return
			case s3tables.ErrCodeNoSuchNamespace:
				writeError(w, http.StatusNotFound, "NoSuchNamespaceException", "Namespace does not exist: "+flattenNamespacePath(dest))
				return
			case s3tables.ErrCodeViewAlreadyExists:
				taken := "View"
				if _, err := s.getTable(r.Context(), bucketName, dest, req.Destination.Name, identityName); err == nil {
					taken = "Table"
				}
				writeError(w, http.StatusConflict, "AlreadyExistsException", fmt.Sprintf("Cannot rename %s to %s. %s already exists",
					fullName(source, req.Source.Name), fullName(dest, req.Destination.Name), taken))
				return
			case s3tables.ErrCodeInvalidRequest:
				writeError(w, http.StatusBadRequest, "BadRequestException", viewErr.Message)
				return
			}
		}
		glog.V(1).Infof("Iceberg: RenameView error: %v", err)
		writeManagerError(w, err)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}
