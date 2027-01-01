package s3tables

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// createViewTarget is the namespace a create resolved to, once the caller has
// been authorized to put a view there.
type createViewTarget struct {
	bucketName         string
	namespaceName      string
	viewName           string
	ownerAccountID     string
	auth               authContext
	namespaceCreatedAt time.Time
}

// authorizeCreateView validates the names a create names and checks the caller
// may create a view in that namespace, writing the error response itself. The
// Iceberg catalog stages the view's metadata file before it registers the view,
// so it runs this gate first through Manager.AuthorizeCreateView.
func (h *S3TablesHandler) authorizeCreateView(w http.ResponseWriter, r *http.Request, filerClient FilerClient, req *CreateViewRequest) (*createViewTarget, error) {
	bucketName, namespaceName, viewName, err := h.parseViewRef(req.TableBucketARN, req.Namespace, req.Name)
	if err != nil {
		h.writeError(w, http.StatusBadRequest, ErrCodeInvalidRequest, err.Error())
		return nil, err
	}

	// A namespace that is missing or unreadable is authorized against the
	// bucket alone, and reported only to a caller that passes.
	namespacePath := GetNamespacePath(bucketName, namespaceName)
	namespaceMetadata, namespace, namespaceErr := h.loadNamespaceMetadata(r.Context(), filerClient, bucketName, namespaceName)

	accountID := h.getAccountID(r)
	bucketPath := GetTableBucketPath(bucketName)
	auth, err := h.loadAuthContext(r, filerClient, namespace, bucketPath)
	if errors.Is(err, filer_pb.ErrNotFound) {
		if !h.authorizeAbsentTarget(r, filerClient, "CreateView", bucketName, namespaceName, "", "", nil) {
			h.writeError(w, http.StatusForbidden, ErrCodeAccessDenied, "not authorized to create view in this namespace")
			return nil, ErrAccessDenied
		}
		h.writeError(w, http.StatusNotFound, ErrCodeNoSuchNamespace, fmt.Sprintf("namespace %s not found", namespaceName))
		return nil, err
	}
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, ErrCodeInternalError, fmt.Sprintf("failed to fetch policies: %v", err))
		return nil, err
	}

	namespaceOwner := auth.bucketMetadata.OwnerAccountID
	if namespaceErr == nil {
		namespaceOwner = namespaceMetadata.OwnerAccountID
	}
	bucketARN := h.generateTableBucketARN(auth.bucketMetadata.OwnerAccountID, bucketName)
	if !h.authorizeViewOp(r, "CreateView", accountID, namespaceOwner, auth.bucketMetadata.OwnerAccountID, auth.bucketMetadata.OwnerIdentity, auth.resourcePolicy, auth.bucketPolicy, bucketARN, bucketName, namespaceName, viewName, auth.bucketTags) {
		h.writeError(w, http.StatusForbidden, ErrCodeAccessDenied, "not authorized to create view in this namespace")
		return nil, ErrAccessDenied
	}
	if namespaceErr != nil {
		if errors.Is(namespaceErr, filer_pb.ErrNotFound) {
			h.writeError(w, http.StatusNotFound, ErrCodeNoSuchNamespace, fmt.Sprintf("namespace %s not found", namespaceName))
		} else {
			h.writeError(w, http.StatusInternalServerError, ErrCodeInternalError, fmt.Sprintf("failed to check namespace: %v", namespaceErr))
		}
		return nil, namespaceErr
	}

	// A view is Iceberg metadata, so it belongs only in a bucket that holds
	// Iceberg tables.
	if auth.bucketMetadata.Format != "" && auth.bucketMetadata.Format != FormatIceberg {
		message := fmt.Sprintf("table bucket %s holds %s tables and cannot hold views", bucketName, auth.bucketMetadata.Format)
		h.writeError(w, http.StatusConflict, ErrCodeConflict, message)
		return nil, fmt.Errorf("%s", message)
	}

	// The view is bound to the namespace record it was authorized against.
	namespaceCreatedAt := boundNamespace(r.Context(), namespaceMetadata.CreatedAt)
	if err := h.refuseClaimedNamespace(w, r, filerClient, namespacePath, namespaceName, isNamespaceCreatedAt(namespaceCreatedAt)); err != nil {
		return nil, err
	}

	return &createViewTarget{
		bucketName:         bucketName,
		namespaceName:      namespaceName,
		viewName:           viewName,
		ownerAccountID:     namespaceMetadata.OwnerAccountID,
		auth:               auth,
		namespaceCreatedAt: namespaceCreatedAt,
	}, nil
}

// handleCreateView creates a new view in a namespace. Views share the table
// storage layout but are tagged ExtendedKeyEntryType="view". Names are unique
// across tables and views in a namespace.
func (h *S3TablesHandler) handleCreateView(w http.ResponseWriter, r *http.Request, filerClient FilerClient) error {
	var req CreateViewRequest
	if err := h.readRequestBody(r, &req); err != nil {
		h.writeError(w, http.StatusBadRequest, ErrCodeInvalidRequest, err.Error())
		return err
	}

	if req.MetadataLocation != "" && !catalogAssignedLocation(r.Context()) {
		h.writeError(w, http.StatusBadRequest, ErrCodeInvalidRequest, ErrClientTableLocation.Error())
		return ErrClientTableLocation
	}

	target, err := h.authorizeCreateView(w, r, filerClient, &req)
	if err != nil {
		return err
	}
	bucketName, namespaceName, viewName, auth := target.bucketName, target.namespaceName, target.viewName, target.auth
	accountID := h.getAccountID(r)

	viewPath := GetTablePath(bucketName, namespaceName, viewName)

	// Reject if a table or view already exists at this name.
	var existing *filer_pb.Entry
	var existingMetadata tableMetadataInternal
	var conflict string
	err = filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		entry, err := h.lookupEntry(r.Context(), client, viewPath)
		if err != nil {
			return err
		}
		existing = entry
		if isUnfinishedCreate(entry.Extended) {
			// Another create wrote this record and may still back it out, so
			// it is not an existing view; the claim below refuses the name.
			return filer_pb.ErrNotFound
		}
		if _, ok := entry.Extended[ExtendedKeyMetadata]; !ok && EntryType(entry.Extended) != EntryTypeView {
			conflict = fmt.Sprintf("%s already exists and is not a table or view", viewName)
			return nil
		}
		if EntryType(entry.Extended) != EntryTypeView {
			conflict = fmt.Sprintf("a table named %s already exists", viewName)
			return nil
		}
		data, ok := entry.Extended[ExtendedKeyMetadata]
		if !ok {
			return fmt.Errorf("%w: %s", ErrAttributeNotFound, ExtendedKeyMetadata)
		}
		return json.Unmarshal(data, &existingMetadata)
	})
	if err == nil {
		if conflict != "" {
			h.writeError(w, http.StatusConflict, ErrCodeViewAlreadyExists, conflict)
			return fmt.Errorf("view name conflict: %s", conflict)
		}
		viewARN := h.generateViewARN(existingMetadata.OwnerAccountID, bucketName, namespaceName+"/"+viewName)
		// only a caller who may read the existing view gets it back
		if !h.authorizeViewOp(r, "GetView", accountID, existingMetadata.OwnerAccountID, auth.bucketMetadata.OwnerAccountID, auth.bucketMetadata.OwnerIdentity, policyFromEntry(existing), auth.bucketPolicy, viewARN, bucketName, namespaceName, viewName, auth.bucketTags) {
			h.writeError(w, http.StatusConflict, ErrCodeViewAlreadyExists, fmt.Sprintf("view %s already exists", viewName))
			return fmt.Errorf("view %s already exists", viewName)
		}
		h.writeJSON(w, http.StatusOK, &CreateViewResponse{
			CreatedAt: existingMetadata.CreatedAt,

			ViewARN:          viewARN,
			VersionToken:     existingMetadata.VersionToken,
			MetadataLocation: existingMetadata.MetadataLocation,
		})
		return nil
	} else if !errors.Is(err, filer_pb.ErrNotFound) && !errors.Is(err, ErrAttributeNotFound) {
		h.writeError(w, http.StatusInternalServerError, ErrCodeInternalError, fmt.Sprintf("failed to check view: %v", err))
		return err
	}

	if err := ValidateMetadataLocation(FormatIceberg, req.MetadataLocation, bucketName, namespaceName); err != nil {
		h.writeError(w, http.StatusBadRequest, ErrCodeInvalidRequest, err.Error())
		return err
	}
	// As for an Iceberg table, a view created without a location gets a
	// directory of its own instead of the one its name makes.
	warehouseLocation := ""
	if req.MetadataLocation == "" {
		warehouseLocation = fmt.Sprintf("s3://%s/%s/%s-%s", bucketName, namespaceName, viewName, uuid.NewString())
	}
	root := CatalogRecordRoot(bucketName, viewPath, FormatIceberg, req.MetadataLocation, warehouseLocation)
	if err := h.refuseClaimedLocation(w, r, filerClient, bucketName, viewPath, root); err != nil {
		return err
	}

	now := time.Now()
	versionToken := generateVersionToken()
	metadata := &tableMetadataInternal{
		Name:             viewName,
		Namespace:        namespaceName,
		Format:           FormatIceberg,
		CreatedAt:        now,
		ModifiedAt:       now,
		OwnerAccountID:   target.ownerAccountID,
		VersionToken:     versionToken,
		MetadataVersion:  max(req.MetadataVersion, 1),
		MetadataLocation: req.MetadataLocation,
		Metadata:         req.Metadata,

		WarehouseLocation: warehouseLocation,
	}

	metadataBytes, err := json.Marshal(metadata)
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, ErrCodeInternalError, "failed to marshal view metadata")
		return err
	}

	err = filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		if err := h.ensureDirectory(r.Context(), client, viewPath); err != nil {
			return err
		}
		attrs := map[string][]byte{
			ExtendedKeyMetadata:  metadataBytes,
			ExtendedKeyEntryType: []byte(EntryTypeView),
			ExtendedKeyDeleting:  []byte(createClaim),
		}
		if err := h.claimCatalogEntryAt(r.Context(), client, bucketName, viewPath, root, attrs, viewPath); err != nil {
			return err
		}
		return h.confirmParent(r.Context(), client, GetNamespacePath(bucketName, namespaceName), isNamespaceCreatedAt(target.namespaceCreatedAt), viewPath, attrs, viewPath)
	})
	if err != nil {
		if errors.Is(err, ErrNameTaken) {
			h.writeError(w, http.StatusConflict, ErrCodeViewAlreadyExists, fmt.Sprintf("view %s already exists", viewName))
			return err
		}
		if errors.Is(err, ErrLocationInUse) {
			h.writeError(w, http.StatusConflict, ErrCodeConflict, err.Error())
			return err
		}
		if errors.Is(err, ErrPublishedRecordChanged) {
			h.writeError(w, http.StatusConflict, ErrCodeConflict, PublishedTableChangedMessage)
			return err
		}
		if errors.Is(err, ErrConcurrentUpdate) {
			h.writeError(w, http.StatusConflict, ErrCodeConflict, "view changed during create, retry the request")
			return err
		}
		if h.writeNamespaceClosedError(w, err, namespaceName) {
			return err
		}
		h.writeError(w, http.StatusInternalServerError, ErrCodeInternalError, "failed to create view")
		return err
	}

	viewARN := h.generateViewARN(metadata.OwnerAccountID, bucketName, namespaceName+"/"+viewName)
	h.writeJSON(w, http.StatusOK, &CreateViewResponse{
		CreatedAt: metadata.CreatedAt,

		ViewARN:          viewARN,
		VersionToken:     versionToken,
		MetadataLocation: metadata.MetadataLocation,
	})
	return nil
}

// handleGetView returns the metadata pointer for a view.
func (h *S3TablesHandler) handleGetView(w http.ResponseWriter, r *http.Request, filerClient FilerClient) error {
	var req GetViewRequest
	if err := h.readRequestBody(r, &req); err != nil {
		h.writeError(w, http.StatusBadRequest, ErrCodeInvalidRequest, err.Error())
		return err
	}

	bucketName, namespace, viewName, err := h.parseViewRef(req.TableBucketARN, req.Namespace, req.Name)
	if err != nil {
		h.writeError(w, http.StatusBadRequest, ErrCodeInvalidRequest, err.Error())
		return err
	}

	viewPath := GetTablePath(bucketName, namespace, viewName)
	var view *filer_pb.Entry
	var metadata tableMetadataInternal
	err = filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		entry, err := h.lookupEntry(r.Context(), client, viewPath)
		if err != nil {
			return err
		}
		// A view whose create has not confirmed its namespace may still be
		// backed out, so it is reported absent.
		if EntryType(entry.Extended) != EntryTypeView || isUnfinishedCreate(entry.Extended) {
			return filer_pb.ErrNotFound
		}
		data, ok := entry.Extended[ExtendedKeyMetadata]
		if !ok {
			return fmt.Errorf("%w: %w: %s", filer_pb.ErrNotFound, ErrAttributeNotFound, ExtendedKeyMetadata)
		}
		view = entry
		return json.Unmarshal(data, &metadata)
	})
	if err != nil {
		if errors.Is(err, filer_pb.ErrNotFound) {
			h.writeError(w, http.StatusNotFound, ErrCodeNoSuchView, fmt.Sprintf("view %s not found", viewName))
		} else {
			h.writeError(w, http.StatusInternalServerError, ErrCodeInternalError, fmt.Sprintf("failed to get view: %v", err))
		}
		return err
	}

	accountID := h.getAccountID(r)
	auth, err := h.loadAuthContext(r, filerClient, view, GetTableBucketPath(bucketName))
	if errors.Is(err, filer_pb.ErrNotFound) {
		h.writeError(w, http.StatusNotFound, ErrCodeNoSuchView, fmt.Sprintf("view %s not found", viewName))
		return err
	}
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, ErrCodeInternalError, fmt.Sprintf("failed to fetch policies: %v", err))
		return err
	}
	viewARN := h.generateViewARN(metadata.OwnerAccountID, bucketName, namespace+"/"+viewName)
	if !h.authorizeViewOp(r, "GetView", accountID, metadata.OwnerAccountID, auth.bucketMetadata.OwnerAccountID, auth.bucketMetadata.OwnerIdentity, auth.resourcePolicy, auth.bucketPolicy, viewARN, bucketName, namespace, viewName, auth.bucketTags) {
		h.writeError(w, http.StatusNotFound, ErrCodeNoSuchView, fmt.Sprintf("view %s not found", viewName))
		return ErrAccessDenied
	}

	h.writeJSON(w, http.StatusOK, &GetViewResponse{
		Name:             metadata.Name,
		ViewARN:          viewARN,
		Namespace:        expandNamespace(metadata.Namespace),
		CreatedAt:        metadata.CreatedAt,
		ModifiedAt:       metadata.ModifiedAt,
		OwnerAccountID:   metadata.OwnerAccountID,
		MetadataLocation: metadata.MetadataLocation,
		MetadataVersion:  metadata.MetadataVersion,
		VersionToken:     metadata.VersionToken,
		Metadata:         metadata.Metadata,

		WarehouseLocation: metadata.WarehouseLocation,
	})
	return nil
}

// handleListViews lists views in a namespace, excluding table entries.
func (h *S3TablesHandler) handleListViews(w http.ResponseWriter, r *http.Request, filerClient FilerClient) error {
	var req ListViewsRequest
	if err := h.readRequestBody(r, &req); err != nil {
		h.writeError(w, http.StatusBadRequest, ErrCodeInvalidRequest, err.Error())
		return err
	}

	if req.TableBucketARN == "" {
		h.writeError(w, http.StatusBadRequest, ErrCodeInvalidRequest, "tableBucketARN is required")
		return fmt.Errorf("tableBucketARN is required")
	}

	bucketName, err := parseBucketNameFromARN(req.TableBucketARN)
	if err != nil {
		h.writeError(w, http.StatusBadRequest, ErrCodeInvalidRequest, err.Error())
		return err
	}

	maxViews := req.MaxViews
	if maxViews <= 0 {
		maxViews = 100
	}
	const maxViewsLimit = 1000
	if maxViews > maxViewsLimit {
		h.writeError(w, http.StatusBadRequest, ErrCodeInvalidRequest, "MaxViews exceeds maximum allowed value")
		return fmt.Errorf("invalid maxViews value: %d", maxViews)
	}

	namespaceName, err := validateNamespace(req.Namespace)
	if err != nil {
		h.writeError(w, http.StatusBadRequest, ErrCodeInvalidRequest, err.Error())
		return err
	}

	var views []ViewSummary
	var paginationToken string
	targetAbsent := false
	err = filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		targetAbsent = false
		namespacePath := GetNamespacePath(bucketName, namespaceName)
		bucketPath := GetTableBucketPath(bucketName)
		var nsMeta namespaceMetadata
		namespace, err := h.lookupEntry(r.Context(), client, namespacePath)
		var data []byte
		if err == nil {
			data, err = extendedAttr(namespace, ExtendedKeyMetadata)
		}
		if err != nil {
			if !errors.Is(err, filer_pb.ErrNotFound) && !errors.Is(err, ErrAttributeNotFound) {
				return err
			}
			targetAbsent = true
			return filer_pb.ErrNotFound
		}
		if err := json.Unmarshal(data, &nsMeta); err != nil {
			return err
		}

		auth, err := h.loadAuthContext(r, &singleClient{client}, namespace, bucketPath)
		if err != nil {
			targetAbsent = errors.Is(err, filer_pb.ErrNotFound)
			return err
		}
		bucketARN := h.generateTableBucketARN(auth.bucketMetadata.OwnerAccountID, bucketName)
		if !h.authorizeViewOp(r, "ListViews", h.getAccountID(r), nsMeta.OwnerAccountID, auth.bucketMetadata.OwnerAccountID, auth.bucketMetadata.OwnerIdentity, auth.resourcePolicy, auth.bucketPolicy, bucketARN, bucketName, namespaceName, "", auth.bucketTags) {
			return ErrAccessDenied
		}

		views, paginationToken, err = h.listViewsInNamespace(r, client, bucketName, namespaceName, req.Prefix, req.ContinuationToken, maxViews)
		return err
	})
	if targetAbsent && !h.authorizeAbsentTarget(r, filerClient, "ListViews", bucketName, namespaceName, "", "", nil) {
		err = ErrAccessDenied
	}
	if err != nil {
		if errors.Is(err, filer_pb.ErrNotFound) {
			views = []ViewSummary{}
			paginationToken = ""
		} else if isAuthError(err) {
			h.writeError(w, http.StatusForbidden, ErrCodeAccessDenied, "Access Denied")
			return err
		} else {
			h.writeError(w, http.StatusInternalServerError, ErrCodeInternalError, fmt.Sprintf("failed to list views: %v", err))
			return err
		}
	}

	h.writeJSON(w, http.StatusOK, &ListViewsResponse{
		Views:             views,
		ContinuationToken: paginationToken,
	})
	return nil
}

func (h *S3TablesHandler) listViewsInNamespace(r *http.Request, client filer_pb.SeaweedFilerClient, bucketName, namespaceName, prefix, continuationToken string, maxViews int) ([]ViewSummary, string, error) {
	namespacePath := GetNamespacePath(bucketName, namespaceName)
	var views []ViewSummary
	lastFileName := continuationToken
	ctx := r.Context()

	for len(views) < maxViews {
		resp, err := client.ListEntries(ctx, &filer_pb.ListEntriesRequest{
			Directory:          namespacePath,
			Limit:              uint32(maxViews * 2),
			StartFromFileName:  lastFileName,
			InclusiveStartFrom: lastFileName == "" || lastFileName == continuationToken,
		})
		if err != nil {
			return nil, "", err
		}

		hasMore := false
		for {
			entry, respErr := resp.Recv()
			if respErr != nil {
				if respErr == io.EOF {
					break
				}
				return nil, "", respErr
			}
			if entry.Entry == nil {
				continue
			}
			if len(views) == 0 && continuationToken != "" && entry.Entry.Name == continuationToken {
				continue
			}

			hasMore = true
			lastFileName = entry.Entry.Name

			if !entry.Entry.IsDirectory || strings.HasPrefix(entry.Entry.Name, ".") {
				continue
			}
			if prefix != "" && !strings.HasPrefix(entry.Entry.Name, prefix) {
				continue
			}
			// Only include view entries; skip tables, untagged entries, and a
			// record its create has not confirmed.
			if EntryType(entry.Entry.Extended) != EntryTypeView || isUnfinishedCreate(entry.Entry.Extended) {
				continue
			}
			data, ok := entry.Entry.Extended[ExtendedKeyMetadata]
			if !ok {
				continue
			}
			var metadata tableMetadataInternal
			if err := json.Unmarshal(data, &metadata); err != nil {
				continue
			}

			views = append(views, ViewSummary{
				Name:       entry.Entry.Name,
				ViewARN:    h.generateViewARN(metadata.OwnerAccountID, bucketName, namespaceName+"/"+entry.Entry.Name),
				Namespace:  expandNamespace(namespaceName),
				CreatedAt:  metadata.CreatedAt,
				ModifiedAt: metadata.ModifiedAt,
			})

			if len(views) >= maxViews {
				return views, lastFileName, nil
			}
		}

		if !hasMore {
			break
		}
	}

	if len(views) < maxViews {
		lastFileName = ""
	}
	return views, lastFileName, nil
}

// updateViewTarget is the view state an update was authorized against: the
// metadata the version-token check reads, the stored values the
// optimistic-concurrency check compares and the fields the response echoes.
type updateViewTarget struct {
	bucketName     string
	namespaceName  string
	viewName       string
	viewPath       string
	viewARN        string
	metadata       tableMetadataInternal
	storedMetadata []byte
	storedPolicy   []byte
}

// authorizeUpdateView validates the names an update names, loads the view and
// the policies governing it, and checks the caller may update it, writing the
// error response itself. Credential vending asks the same question without
// updating anything, so it runs this gate through Manager.AuthorizeUpdateView.
func (h *S3TablesHandler) authorizeUpdateView(w http.ResponseWriter, r *http.Request, filerClient FilerClient, req *UpdateViewRequest) (*updateViewTarget, error) {
	bucketName, namespaceName, viewName, err := h.parseViewRef(req.TableBucketARN, req.Namespace, req.Name)
	if err != nil {
		h.writeError(w, http.StatusBadRequest, ErrCodeInvalidRequest, err.Error())
		return nil, err
	}

	// As for tables: the shape now, where it may point once authorized.
	if _, err := validateMetadataLocationShape(req.MetadataLocation, bucketName); err != nil {
		h.writeError(w, http.StatusBadRequest, ErrCodeInvalidRequest, err.Error())
		return nil, err
	}

	viewPath := GetTablePath(bucketName, namespaceName, viewName)
	var view *filer_pb.Entry
	var metadata tableMetadataInternal
	var storedMetadata []byte
	err = filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		entry, err := h.lookupEntry(r.Context(), client, viewPath)
		if err != nil {
			return err
		}
		if EntryType(entry.Extended) != EntryTypeView || isUnfinishedCreate(entry.Extended) {
			return filer_pb.ErrNotFound
		}
		data, ok := entry.Extended[ExtendedKeyMetadata]
		if !ok {
			return fmt.Errorf("%w: %w: %s", filer_pb.ErrNotFound, ErrAttributeNotFound, ExtendedKeyMetadata)
		}
		view, storedMetadata = entry, data
		return json.Unmarshal(data, &metadata)
	})
	if err != nil {
		if errors.Is(err, filer_pb.ErrNotFound) {
			h.writeError(w, http.StatusNotFound, ErrCodeNoSuchView, "view not found")
		} else {
			h.writeError(w, http.StatusInternalServerError, ErrCodeInternalError, err.Error())
		}
		return nil, err
	}

	accountID := h.getAccountID(r)
	auth, err := h.loadAuthContext(r, filerClient, view, GetTableBucketPath(bucketName))
	if errors.Is(err, filer_pb.ErrNotFound) {
		h.writeError(w, http.StatusNotFound, ErrCodeNoSuchView, "view not found")
		return nil, err
	}
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, ErrCodeInternalError, err.Error())
		return nil, err
	}
	viewARN := h.generateViewARN(metadata.OwnerAccountID, bucketName, namespaceName+"/"+viewName)
	if !h.authorizeViewOp(r, "UpdateView", accountID, metadata.OwnerAccountID, auth.bucketMetadata.OwnerAccountID, auth.bucketMetadata.OwnerIdentity, auth.resourcePolicy, auth.bucketPolicy, viewARN, bucketName, namespaceName, viewName, auth.bucketTags) {
		if h.authorizeViewOp(r, "GetView", accountID, metadata.OwnerAccountID, auth.bucketMetadata.OwnerAccountID, auth.bucketMetadata.OwnerIdentity, auth.resourcePolicy, auth.bucketPolicy, viewARN, bucketName, namespaceName, viewName, auth.bucketTags) {
			h.writeError(w, http.StatusForbidden, ErrCodeAccessDenied, "not authorized to update view")
		} else {
			h.writeError(w, http.StatusNotFound, ErrCodeNoSuchView, "view not found")
		}
		return nil, NewAuthError("UpdateView", accountID, "not authorized to update view")
	}

	if err := h.refuseUpdatedMetadataLocation(w, r, filerClient, bucketName, namespaceName, viewPath, &metadata, req.MetadataLocation); err != nil {
		return nil, err
	}

	return &updateViewTarget{
		bucketName:     bucketName,
		namespaceName:  namespaceName,
		viewName:       viewName,
		viewPath:       viewPath,
		viewARN:        viewARN,
		metadata:       metadata,
		storedMetadata: storedMetadata,
		storedPolicy:   []byte(auth.resourcePolicy),
	}, nil
}

// handleUpdateView replaces the metadata pointer for a view, mirroring UpdateTable.
func (h *S3TablesHandler) handleUpdateView(w http.ResponseWriter, r *http.Request, filerClient FilerClient) error {
	var req UpdateViewRequest
	if err := h.readRequestBody(r, &req); err != nil {
		h.writeError(w, http.StatusBadRequest, ErrCodeInvalidRequest, err.Error())
		return err
	}

	target, err := h.authorizeUpdateView(w, r, filerClient, &req)
	if err != nil {
		return err
	}
	metadata := target.metadata
	viewPath := target.viewPath

	if req.VersionToken != "" && req.VersionToken != metadata.VersionToken {
		h.writeError(w, http.StatusConflict, ErrCodeConflict, "Version token mismatch")
		return ErrVersionTokenMismatch
	}

	if req.Metadata != nil {
		if metadata.Metadata == nil {
			metadata.Metadata = &TableMetadata{}
		}
		if req.Metadata.Iceberg != nil {
			if metadata.Metadata.Iceberg == nil {
				metadata.Metadata.Iceberg = &IcebergMetadata{}
			}
			if req.Metadata.Iceberg.TableUUID != "" {
				metadata.Metadata.Iceberg.TableUUID = req.Metadata.Iceberg.TableUUID
			}
		}
		if len(req.Metadata.FullMetadata) > 0 {
			metadata.Metadata.FullMetadata = req.Metadata.FullMetadata
		}
	}
	newRoot := CatalogRecordRoot(target.bucketName, viewPath, metadata.Format, req.MetadataLocation, metadata.WarehouseLocation)
	movesRoot := req.MetadataLocation != "" && newRoot != metadata.root(target.bucketName, viewPath)
	if movesRoot {
		h.writeError(w, http.StatusBadRequest, ErrCodeInvalidRequest, ErrLocationMove.Error())
		return ErrLocationMove
	}
	if req.MetadataLocation != "" {
		metadata.MetadataLocation = req.MetadataLocation
	}
	if req.MetadataVersion > 0 {
		metadata.MetadataVersion = req.MetadataVersion
	} else if metadata.MetadataVersion == 0 {
		metadata.MetadataVersion = 1
	}
	metadata.ModifiedAt = time.Now()
	metadata.VersionToken = generateVersionToken()

	metadataBytes, err := json.Marshal(metadata)
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, ErrCodeInternalError, "failed to marshal metadata")
		return err
	}

	// Conditional on the record this request read and authorized against, as
	// UpdateTable's write is: a concurrent update would otherwise be dropped,
	// and a view deleted and created again under the name would take a write
	// nobody authorized for it.
	err = filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		write := func(extended map[string][]byte) error {
			if !bytes.Equal(extended[ExtendedKeyMetadata], target.storedMetadata) {
				return fmt.Errorf("%w: %s", ErrConcurrentUpdate, ExtendedKeyMetadata)
			}
			if !bytes.Equal(extended[ExtendedKeyPolicy], target.storedPolicy) {
				return fmt.Errorf("%w: %s", ErrConcurrentUpdate, ExtendedKeyPolicy)
			}
			extended[ExtendedKeyMetadata] = metadataBytes
			delete(extended, ExtendedKeyMoving)
			return nil
		}
		if !movesRoot {
			return h.mutateCatalogRecord(r.Context(), client, viewPath, write)
		}
		return h.moveCatalogRecord(r.Context(), client, target.bucketName, viewPath, newRoot, target.storedMetadata, metadataBytes, write)
	})
	if err != nil {
		if errors.Is(err, ErrLocationInUse) {
			h.writeError(w, http.StatusConflict, ErrCodeConflict, err.Error())
			return err
		}
		if errors.Is(err, ErrConcurrentUpdate) {
			h.writeError(w, http.StatusConflict, ErrCodeConflict, "view changed concurrently, retry the request")
			return err
		}
		if errors.Is(err, filer_pb.ErrNotFound) {
			h.writeError(w, http.StatusNotFound, ErrCodeNoSuchView, fmt.Sprintf("view %s not found", target.viewName))
			return err
		}
		h.writeError(w, http.StatusInternalServerError, ErrCodeInternalError, "failed to update metadata")
		return err
	}

	h.writeJSON(w, http.StatusOK, &UpdateViewResponse{
		ViewARN:          target.viewARN,
		MetadataLocation: metadata.MetadataLocation,
		VersionToken:     metadata.VersionToken,
	})
	return nil
}

// completedViewMetadata returns entry's metadata if it is a view whose create
// has finished, checking token against it when token is set.
func completedViewMetadata(entry *filer_pb.Entry, token string) (tableMetadataInternal, error) {
	var metadata tableMetadataInternal
	if EntryType(entry.Extended) != EntryTypeView || isUnfinishedCreate(entry.Extended) {
		return metadata, filer_pb.ErrNotFound
	}
	data, ok := entry.Extended[ExtendedKeyMetadata]
	if !ok {
		return metadata, fmt.Errorf("%w: %w: %s", filer_pb.ErrNotFound, ErrAttributeNotFound, ExtendedKeyMetadata)
	}
	if err := json.Unmarshal(data, &metadata); err != nil {
		return metadata, err
	}
	if token != "" && metadata.VersionToken != token {
		return metadata, ErrVersionTokenMismatch
	}
	return metadata, nil
}

// viewPathHoldsOtherFiles reports whether files at the view's name may not be
// its own: it keeps them elsewhere, another record keeps its own there, or some
// are not the view's.
func viewPathHoldsOtherFiles(ctx context.Context, client filer_pb.SeaweedFilerClient, bucketName, viewPath string, view *tableMetadataInternal) (bool, error) {
	if view.root(bucketName, viewPath) != viewPath {
		return true, nil
	}
	// A rename can move a record past one look.
	for range 2 {
		if err := checkLocationUnclaimed(ctx, client, bucketName, viewPath, viewPath); errors.Is(err, ErrLocationInUse) {
			return true, nil
		} else if err != nil {
			return false, err
		}
	}
	return ViewHoldsFiles(ctx, client, viewPath, view.CreatedAt)
}

// handleDeleteView deletes a view.
func (h *S3TablesHandler) handleDeleteView(w http.ResponseWriter, r *http.Request, filerClient FilerClient) error {
	var req DeleteViewRequest
	if err := h.readRequestBody(r, &req); err != nil {
		h.writeError(w, http.StatusBadRequest, ErrCodeInvalidRequest, err.Error())
		return err
	}

	bucketName, namespaceName, viewName, err := h.parseViewRef(req.TableBucketARN, req.Namespace, req.Name)
	if err != nil {
		h.writeError(w, http.StatusBadRequest, ErrCodeInvalidRequest, err.Error())
		return err
	}

	viewPath := GetTablePath(bucketName, namespaceName, viewName)
	var view *filer_pb.Entry
	var metadata tableMetadataInternal
	err = filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		var err error
		if view, err = h.lookupEntry(r.Context(), client, viewPath); err != nil {
			return err
		}
		metadata, err = completedViewMetadata(view, "")
		return err
	})
	if err != nil {
		if errors.Is(err, filer_pb.ErrNotFound) {
			h.writeError(w, http.StatusNotFound, ErrCodeNoSuchView, fmt.Sprintf("view %s not found", viewName))
		} else {
			h.writeError(w, http.StatusInternalServerError, ErrCodeInternalError, fmt.Sprintf("failed to check view: %v", err))
		}
		return err
	}

	accountID := h.getAccountID(r)
	auth, err := h.loadAuthContext(r, filerClient, view, GetTableBucketPath(bucketName))
	if errors.Is(err, filer_pb.ErrNotFound) {
		h.writeError(w, http.StatusNotFound, ErrCodeNoSuchView, fmt.Sprintf("view %s not found", viewName))
		return err
	}
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, ErrCodeInternalError, err.Error())
		return err
	}
	viewARN := h.generateViewARN(metadata.OwnerAccountID, bucketName, namespaceName+"/"+viewName)
	if !h.authorizeViewOp(r, "DeleteView", accountID, metadata.OwnerAccountID, auth.bucketMetadata.OwnerAccountID, auth.bucketMetadata.OwnerIdentity, auth.resourcePolicy, auth.bucketPolicy, viewARN, bucketName, namespaceName, viewName, auth.bucketTags) {
		if h.authorizeViewOp(r, "GetView", accountID, metadata.OwnerAccountID, auth.bucketMetadata.OwnerAccountID, auth.bucketMetadata.OwnerIdentity, auth.resourcePolicy, auth.bucketPolicy, viewARN, bucketName, namespaceName, viewName, auth.bucketTags) {
			h.writeError(w, http.StatusForbidden, ErrCodeAccessDenied, "not authorized to delete view")
		} else {
			h.writeError(w, http.StatusNotFound, ErrCodeNoSuchView, fmt.Sprintf("view %s not found", viewName))
		}
		return NewAuthError("DeleteView", accountID, "not authorized to delete view")
	}
	if req.VersionToken != "" && metadata.VersionToken != req.VersionToken {
		h.writeError(w, http.StatusConflict, ErrCodeConflict, "version token mismatch")
		return ErrVersionTokenMismatch
	}

	recordOnly := false
	err = filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		entry, err := h.lookupEntry(r.Context(), client, viewPath)
		if err != nil {
			return err
		}
		current, err := completedViewMetadata(entry, req.VersionToken)
		if err != nil {
			return err
		}
		// Authorization ran on the first read; only that same record may be deleted.
		if current.VersionToken != metadata.VersionToken {
			return ErrConcurrentUpdate
		}
		keepData, err := viewPathHoldsOtherFiles(r.Context(), client, bucketName, viewPath, &current)
		recordOnly = keepData
		if err != nil {
			return err
		}
		purgeDir, err := viewPurgeDir(r.Context(), client, bucketName, viewPath, &current)
		if err != nil {
			return err
		}
		// The claim holds only while the view is as authorization read it, so
		// a policy changed, set or removed since then sends the delete back.
		claimed := snapshotExtended(view.Extended)
		claim := newDeleteClaim()
		claimed[ExtendedKeyDeleting] = []byte(claim)
		if err := h.claimCatalogRecord(r.Context(), client, viewPath, snapshotExtended(view.Extended), claim); err != nil {
			return err
		}
		release := func(err error) error {
			if relErr := h.releaseCatalogRecord(context.WithoutCancel(r.Context()), client, viewPath, claimed); relErr != nil {
				glog.Warningf("delete view %s: release claim: %v", viewPath, relErr)
			}
			return err
		}
		if purgeDir != "" {
			if err := h.purgeRecordRoot(r.Context(), client, bucketName, viewPath, purgeDir, claimed); err != nil {
				return release(err)
			}
		}
		if keepData {
			return h.removeExtendedAttributesIf(context.WithoutCancel(r.Context()), client, viewPath, claimed, catalogRecordKeys...)
		}
		if err := h.deleteDirectoryIfMatches(r.Context(), client, viewPath, &filer_pb.Entry{Extended: claimed}); err != nil {
			return release(err)
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, ErrConcurrentUpdate) {
			h.writeError(w, http.StatusConflict, ErrCodeConflict, "view changed during delete, retry the request")
			return err
		}
		if errors.Is(err, ErrLocationInUse) || errors.Is(err, ErrObjectLocked) {
			h.writeError(w, http.StatusConflict, ErrCodeConflict, err.Error())
			return err
		}
		if errors.Is(err, filer_pb.ErrNotFound) {
			h.writeError(w, http.StatusNotFound, ErrCodeNoSuchView, fmt.Sprintf("view %s not found", viewName))
			return err
		}
		if errors.Is(err, ErrVersionTokenMismatch) {
			h.writeError(w, http.StatusConflict, ErrCodeConflict, "version token mismatch")
			return err
		}
		h.writeError(w, http.StatusInternalServerError, ErrCodeInternalError, "failed to delete view")
		return err
	}
	if recordOnly {
		// A name path with nothing in it goes too: CreateView refuses one.
		_ = filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
			h.removeLeftoverDirectory(context.WithoutCancel(r.Context()), client, viewPath)
			return nil
		})
	}

	h.writeJSON(w, http.StatusOK, nil)
	return nil
}

// viewPurgeDir returns the directory the catalog assigned to a view created
// without a location, to be deleted with it, or "" for any other view. It fails
// with ErrObjectLocked when a view's files outside its own path are under
// Object Lock. Files that are not only this view's outlive it, so they are
// neither deleted nor do they keep it.
func viewPurgeDir(ctx context.Context, client filer_pb.SeaweedFilerClient, bucketName, viewPath string, metadata *tableMetadataInternal) (string, error) {
	root := metadata.root(bucketName, viewPath)
	if root == viewPath {
		return "", nil
	}
	if err := checkLocationUnclaimed(ctx, client, bucketName, viewPath, root); errors.Is(err, ErrLocationInUse) {
		return "", nil
	} else if err != nil {
		return "", err
	}
	if holds, err := ViewHoldsFiles(ctx, client, root, metadata.CreatedAt); holds || err != nil {
		return "", err
	}
	if err := CheckNoObjectLock(ctx, client, root, nil); err != nil {
		return "", err
	}
	if root != warehouseDir(metadata.WarehouseLocation) {
		return "", nil
	}
	return root, nil
}

// parseViewRef validates and resolves a (bucketARN, namespace, name) triple.
func (h *S3TablesHandler) parseViewRef(bucketARN string, namespace []string, name string) (bucketName, namespaceName, viewName string, err error) {
	if bucketARN == "" || len(namespace) == 0 || name == "" {
		return "", "", "", fmt.Errorf("tableBucketARN, namespace, and name are required")
	}
	if bucketName, err = parseBucketNameFromARN(bucketARN); err != nil {
		return "", "", "", err
	}
	if namespaceName, err = validateNamespace(namespace); err != nil {
		return "", "", "", err
	}
	if viewName, err = validateTableName(name); err != nil {
		return "", "", "", err
	}
	return bucketName, namespaceName, viewName, nil
}

// authContext is what a view operation, or a read check on an existing table,
// is authorized against: the policy of the entry it read and the metadata,
// policy and tags of its bucket.
type authContext struct {
	resourcePolicy string
	bucketPolicy   string
	bucketTags     map[string]string
	bucketMetadata tableBucketMetadata
}

// loadAuthContext reads the bucket once and returns it, with the policy of
// resource, the view, namespace or table entry the caller already read. It fails
// with ErrNotFound when the bucket was deleted since: the resource is gone too,
// and the caller answers as if it had never found it. A nil resource has no policy.
func (h *S3TablesHandler) loadAuthContext(r *http.Request, filerClient FilerClient, resource *filer_pb.Entry, bucketPath string) (authContext, error) {
	auth := authContext{bucketTags: map[string]string{}}
	if resource != nil {
		auth.resourcePolicy = policyFromEntry(resource)
	}
	err := filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		bucket, err := h.lookupEntry(r.Context(), client, bucketPath)
		if err != nil {
			return fmt.Errorf("failed to fetch bucket metadata: %w", err)
		}
		if data, err := extendedAttr(bucket, ExtendedKeyMetadata); err == nil {
			if err := json.Unmarshal(data, &auth.bucketMetadata); err != nil {
				return fmt.Errorf("failed to unmarshal bucket metadata: %w", err)
			}
		}
		auth.bucketPolicy = policyFromEntry(bucket)
		tags, err := tagsFromEntry(bucket)
		if err != nil {
			return err
		}
		if tags != nil {
			auth.bucketTags = tags
		}
		return nil
	})
	if err != nil {
		return authContext{}, err
	}
	return auth, nil
}

// authorizeViewOp evaluates the resource and bucket policies for a view operation.
func (h *S3TablesHandler) authorizeViewOp(r *http.Request, operation, principal, resourceOwner, bucketOwner, ownerIdentity, resourcePolicy, bucketPolicy, resourceARN, bucketName, namespace, viewName string, bucketTags map[string]string) bool {
	identityActions := getIdentityActions(r)
	ctx := &PolicyContext{
		TrustedIssuers:   h.trustedIssuers(r),
		Subject:          callerSubject(r),
		CallerArns:       callerArns(r),
		IsLocalAccountID: h.localAccountIDs,
		TableBucketName:  bucketName,
		Namespace:        namespace,
		TableName:        viewName,
		TableBucketTags:  bucketTags,
		IdentityActions:  identityActions,
		ActionBoundary:   h.actionBoundaryFor(r),
		IdentityPolicy:   h.identityPolicyFor(r),
		isOwner:          h.ownerCheck(r, ownerIdentity),
		DefaultAllow:     h.defaultAllowFor(r),
	}
	bucketARN := h.generateTableBucketARN(bucketOwner, bucketName)
	if resourceARN == bucketARN {
		ctx.ResourceTags = bucketTags
	}
	if operation == "CreateView" {
		return checkCreatePermission(operation, principal, resourceOwner, resourcePolicy,
			h.generateViewARN(resourceOwner, bucketName, namespace+"/"+viewName), bucketTags,
			bucketOwner, bucketPolicy, bucketARN, ctx)
	}
	return CheckTableOrBucketPermission(operation, principal,
		resourceOwner, resourcePolicy, resourceARN,
		bucketOwner, bucketPolicy, bucketARN, ctx)
}

// singleClient adapts a bound filer client to the FilerClient interface so the
// shared helpers can be reused inside an existing WithFilerClient closure.
type singleClient struct {
	client filer_pb.SeaweedFilerClient
}

func (s *singleClient) WithFilerClient(streamingMode bool, fn func(client filer_pb.SeaweedFilerClient) error) error {
	return fn(s.client)
}
