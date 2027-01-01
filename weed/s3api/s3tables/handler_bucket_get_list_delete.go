package s3tables

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// handleGetTableBucket gets details of a table bucket
func (h *S3TablesHandler) handleGetTableBucket(w http.ResponseWriter, r *http.Request, filerClient FilerClient) error {
	// Check permission

	var req GetTableBucketRequest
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

	resp, _, err := h.getTableBucket(w, r, filerClient, bucketName)
	if err != nil {
		return err
	}
	h.writeJSON(w, http.StatusOK, resp)
	return nil
}

// getTableBucket reads a table bucket's record and checks the caller may get
// it, answering a failure on w as GetTableBucket does. It looks the bucket up
// once and returns that entry too, for a caller that needs more of its
// attributes than the record holds.
func (h *S3TablesHandler) getTableBucket(w http.ResponseWriter, r *http.Request, filerClient FilerClient, bucketName string) (*GetTableBucketResponse, *filer_pb.Entry, error) {
	bucketPath := GetTableBucketPath(bucketName)

	var entry *filer_pb.Entry
	var metadata tableBucketMetadata
	var bucketPolicy string
	var bucketTags map[string]string
	err := filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		var err error
		if entry, err = h.lookupEntry(r.Context(), client, bucketPath); err != nil {
			return err
		}
		data, err := extendedAttr(entry, ExtendedKeyMetadata)
		if err != nil {
			return err
		}
		if err := json.Unmarshal(data, &metadata); err != nil {
			return fmt.Errorf("failed to unmarshal metadata: %w", err)
		}

		// Fetch bucket policy if it exists
		policyData, err := extendedAttr(entry, ExtendedKeyPolicy)
		if err == nil {
			bucketPolicy = string(policyData)
		} else if !errors.Is(err, ErrAttributeNotFound) {
			return fmt.Errorf("failed to fetch bucket policy: %v", err)
		}
		if h.readsBucketTags(r, bucketPolicy) {
			if bucketTags, err = tagsFromEntry(entry); err != nil {
				return err
			}
		}

		return nil
	})

	if err != nil {
		if errors.Is(err, filer_pb.ErrNotFound) || errors.Is(err, ErrAttributeNotFound) {
			h.writeError(w, http.StatusNotFound, ErrCodeNoSuchBucket, fmt.Sprintf("table bucket %s not found", bucketName))
		} else {
			h.writeError(w, http.StatusInternalServerError, ErrCodeInternalError, fmt.Sprintf("failed to get table bucket: %v", err))
		}
		return nil, nil, err
	}

	bucketARN := h.generateTableBucketARN(metadata.OwnerAccountID, bucketName)
	principal := h.getAccountID(r)
	identityActions := getIdentityActions(r)
	if !CheckPermissionWithContext("GetTableBucket", principal, metadata.OwnerAccountID, bucketPolicy, bucketARN, &PolicyContext{
		TrustedIssuers:   h.trustedIssuers(r),
		Subject:          callerSubject(r),
		CallerArns:       callerArns(r),
		IsLocalAccountID: h.localAccountIDs,
		TableBucketName:  bucketName,
		TableBucketTags:  bucketTags,
		ResourceTags:     bucketTags,
		IdentityActions:  identityActions,
		ActionBoundary:   h.actionBoundaryFor(r),
		IdentityPolicy:   h.identityPolicyFor(r),
		isOwner:          h.ownerCheck(r, metadata.OwnerIdentity),
		DefaultAllow:     h.defaultAllowFor(r),
	}) {
		h.writeError(w, http.StatusNotFound, ErrCodeNoSuchBucket, fmt.Sprintf("table bucket %s not found", bucketName))
		return nil, nil, ErrAccessDenied
	}

	return &GetTableBucketResponse{
		ARN:                     h.generateTableBucketARN(metadata.OwnerAccountID, bucketName),
		Name:                    metadata.Name,
		OwnerAccountID:          metadata.OwnerAccountID,
		CreatedAt:               metadata.CreatedAt,
		Format:                  metadata.Format,
		EncryptionConfiguration: metadata.EncryptionConfiguration,
	}, entry, nil
}

// handleListTableBuckets lists all table buckets
func (h *S3TablesHandler) handleListTableBuckets(w http.ResponseWriter, r *http.Request, filerClient FilerClient) error {
	var req ListTableBucketsRequest
	if err := h.readRequestBody(r, &req); err != nil {
		h.writeError(w, http.StatusBadRequest, ErrCodeInvalidRequest, err.Error())
		return err
	}

	// No account-level grant is needed: visibility is enforced per bucket below, so
	// an owner can list its own buckets and others are filtered out.
	accountID := h.getAccountID(r)
	if identityPolicyDenies("ListTableBuckets", h.generateTableBucketARN(accountID, "*"), &PolicyContext{IdentityPolicy: h.identityPolicyFor(r)}) {
		h.writeError(w, http.StatusForbidden, ErrCodeAccessDenied, "not authorized to list table buckets")
		return NewAuthError("ListTableBuckets", accountID, "not authorized to list table buckets")
	}

	maxBuckets := req.MaxBuckets
	if maxBuckets <= 0 {
		maxBuckets = 100
	}
	// Cap to prevent uint32 overflow when used in uint32(maxBuckets*2)
	const maxBucketsLimit = 1000
	if maxBuckets > maxBucketsLimit {
		h.writeError(w, http.StatusBadRequest, ErrCodeInvalidRequest, "MaxBuckets exceeds maximum allowed value")
		return fmt.Errorf("invalid maxBuckets value: %d", maxBuckets)
	}

	var buckets []TableBucketSummary

	lastFileName := req.ContinuationToken
	err := filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		for len(buckets) < maxBuckets {
			resp, err := client.ListEntries(r.Context(), &filer_pb.ListEntriesRequest{
				Directory:          TablesPath,
				Limit:              uint32(maxBuckets * 2), // Fetch more than needed to account for filtering
				StartFromFileName:  lastFileName,
				InclusiveStartFrom: lastFileName == "" || lastFileName == req.ContinuationToken,
			})
			if err != nil {
				return err
			}

			hasMore := false
			for {
				entry, respErr := resp.Recv()
				if respErr != nil {
					if respErr == io.EOF {
						break
					}
					return respErr
				}
				if entry.Entry == nil {
					continue
				}

				// Skip the start item if it was included in the previous page
				if len(buckets) == 0 && req.ContinuationToken != "" && entry.Entry.Name == req.ContinuationToken {
					continue
				}

				hasMore = true
				lastFileName = entry.Entry.Name

				if !entry.Entry.IsDirectory {
					continue
				}

				// Skip entries starting with "."
				if strings.HasPrefix(entry.Entry.Name, ".") {
					continue
				}

				// Apply prefix filter
				if req.Prefix != "" && !strings.HasPrefix(entry.Entry.Name, req.Prefix) {
					continue
				}

				if !IsTableBucketEntry(entry.Entry) {
					continue
				}

				// Read metadata from extended attribute
				data, ok := entry.Entry.Extended[ExtendedKeyMetadata]
				if !ok {
					continue
				}

				var metadata tableBucketMetadata
				if err := json.Unmarshal(data, &metadata); err != nil {
					continue
				}

				bucketPolicy := string(entry.Entry.Extended[ExtendedKeyPolicy])
				var bucketTags map[string]string
				if tagData, ok := entry.Entry.Extended[ExtendedKeyTags]; ok && h.readsBucketTags(r, bucketPolicy) {
					if err := json.Unmarshal(tagData, &bucketTags); err != nil {
						continue
					}
				}

				bucketARN := h.generateTableBucketARN(metadata.OwnerAccountID, entry.Entry.Name)
				identityActions := getIdentityActions(r)
				ctx := &PolicyContext{
					TrustedIssuers:   h.trustedIssuers(r),
					Subject:          callerSubject(r),
					CallerArns:       callerArns(r),
					IsLocalAccountID: h.localAccountIDs,
					TableBucketName:  entry.Entry.Name,
					TableBucketTags:  bucketTags,
					ResourceTags:     bucketTags,
					IdentityActions:  identityActions,
					ActionBoundary:   h.actionBoundaryFor(r),
					IdentityPolicy:   h.identityPolicyFor(r),
					isOwner:          h.ownerCheck(r, metadata.OwnerIdentity),
					DefaultAllow:     h.defaultAllowFor(r),
				}
				// A grant to list table buckets covers those of the caller's own account.
				if !CheckPermissionWithContext("GetTableBucket", accountID, metadata.OwnerAccountID, bucketPolicy, bucketARN, ctx) &&
					(accountID != metadata.OwnerAccountID || deniedByPolicy("GetTableBucket", accountID, bucketPolicy, bucketARN, ctx) ||
						!CheckPermissionWithContext("ListTableBuckets", accountID, metadata.OwnerAccountID, bucketPolicy, bucketARN, ctx)) {
					continue
				}

				buckets = append(buckets, TableBucketSummary{
					ARN:       bucketARN,
					Name:      entry.Entry.Name,
					CreatedAt: metadata.CreatedAt,
					Format:    metadata.Format,
				})

				if len(buckets) >= maxBuckets {
					return nil
				}
			}

			if !hasMore {
				break
			}
		}

		return nil
	})

	if err != nil {
		// Check if it's a "not found" error - return empty list in that case
		if errors.Is(err, filer_pb.ErrNotFound) {
			buckets = []TableBucketSummary{}
		} else {
			// For other errors, return error response
			h.writeError(w, http.StatusInternalServerError, ErrCodeInternalError, fmt.Sprintf("failed to list table buckets: %v", err))
			return err
		}
	}

	paginationToken := ""
	if len(buckets) >= maxBuckets {
		paginationToken = lastFileName
	}

	resp := &ListTableBucketsResponse{
		TableBuckets:      buckets,
		ContinuationToken: paginationToken,
	}

	h.writeJSON(w, http.StatusOK, resp)
	return nil
}

// handleDeleteTableBucket deletes a table bucket
func (h *S3TablesHandler) handleDeleteTableBucket(w http.ResponseWriter, r *http.Request, filerClient FilerClient) error {

	var req DeleteTableBucketRequest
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

	bucketPath := GetTableBucketPath(bucketName)

	// Check if bucket exists and perform ownership + emptiness check in one block
	var metadata tableBucketMetadata
	var bucketPolicy string
	hasChildren := false
	heldDir := ""
	unfinishedNamespace := ""
	// What the scan found besides namespaces: the bare directories — a deleted
	// namespace's leftovers or hidden ones — and the hidden files, each as it
	// was seen.
	var leftovers, hidden []*filer_pb.Entry
	// The claim this delete holds on the bucket. It goes with the bucket when it
	// is deleted; any other way out lifts it, or the bucket would refuse every
	// create. bucketClaimed is the bucket's record as the claim left it, which the
	// removal has to find.
	bucketClaim := ""
	var bucketClaimed map[string][]byte
	defer func() {
		if bucketClaim == "" {
			return
		}
		// A claim left behind refuses every create in the bucket until the next
		// delete replaces it, so a failed release is retried.
		if err := filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
			h.releaseDeleteClaim(r.Context(), client, bucketPath, bucketClaim)
			return nil
		}); err != nil {
			glog.Warningf("release delete claim on %s: %v", bucketPath, err)
		}
	}()
	err = filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		// 1. Get metadata, policy and tags for ownership check, from one lookup
		bucket, err := h.lookupEntry(r.Context(), client, bucketPath)
		if err != nil {
			return err
		}
		data, err := bucketMetadataAttr(bucket)
		if err != nil {
			return err
		}
		if err := json.Unmarshal(data, &metadata); err != nil {
			return fmt.Errorf("failed to unmarshal metadata: %w", err)
		}
		if otherTableBucket(r.Context(), metadata.CreatedAt) {
			return filer_pb.ErrNotFound
		}

		bucketPolicy = policyFromEntry(bucket)
		var bucketTags map[string]string
		if h.readsBucketTags(r, bucketPolicy) {
			if bucketTags, err = tagsFromEntry(bucket); err != nil {
				return err
			}
		}

		bucketARN := h.generateTableBucketARN(metadata.OwnerAccountID, bucketName)
		principal := h.getAccountID(r)
		identityActions := getIdentityActions(r)
		if !CheckPermissionWithContext("DeleteTableBucket", principal, metadata.OwnerAccountID, bucketPolicy, bucketARN, &PolicyContext{
			TrustedIssuers:   h.trustedIssuers(r),
			Subject:          callerSubject(r),
			CallerArns:       callerArns(r),
			IsLocalAccountID: h.localAccountIDs,
			TableBucketName:  bucketName,
			TableBucketTags:  bucketTags,
			ResourceTags:     bucketTags,
			IdentityActions:  identityActions,
			ActionBoundary:   h.actionBoundaryFor(r),
			IdentityPolicy:   h.identityPolicyFor(r),
			isOwner:          h.ownerCheck(r, metadata.OwnerIdentity),
			DefaultAllow:     h.defaultAllowFor(r),
		}) {
			return NewAuthError("DeleteTableBucket", principal, fmt.Sprintf("not authorized to delete bucket %s", bucketName))
		}

		// 2. Claim the bucket before scanning it. CreateNamespace refuses a
		// claimed bucket and checks it again after its write, so a namespace is
		// either seen by the scan below or backed out. The bucket is removed only
		// while it still carries this claim: once another delete has replaced or
		// lifted it, a create may have passed that check, and this delete answers
		// 409 instead. A claim an earlier delete left behind is replaced. Only the
		// bucket authorized above is claimed: one deleted and created again under
		// the same name since then is another bucket and reads as gone.
		bucketClaim, bucketClaimed, err = h.claimForDelete(r.Context(), client, bucketPath, isTableBucketCreatedAt(metadata.CreatedAt))
		if err != nil {
			return err
		}

		// 3. Check if bucket is empty. A file, an S3 object stored on a directory
		// entry, or a namespace is a child. A bare directory is what a deleted
		// namespace leaves behind to keep the data under it, so it is only a
		// child while it still holds a file. The scan
		// pages through the whole bucket: the first page may be nothing but bare
		// directories sorted ahead of the namespaces.
		lastFileName := ""
		for !hasChildren {
			resp, err := client.ListEntries(r.Context(), &filer_pb.ListEntriesRequest{
				Directory:          bucketPath,
				Limit:              10,
				StartFromFileName:  lastFileName,
				InclusiveStartFrom: lastFileName == "",
			})
			if err != nil {
				return err
			}

			hasMore := false
			for {
				entry, err := resp.Recv()
				if err != nil {
					if err == io.EOF {
						break
					}
					return err
				}
				if entry.Entry == nil {
					continue
				}
				hasMore = true
				lastFileName = entry.Entry.Name
				// Hidden entries are never children. A hidden directory can
				// hold files the same way a leftover does, so it waits with
				// them for the walk; a hidden file is removed by name.
				if strings.HasPrefix(entry.Entry.Name, ".") {
					if entry.Entry.IsDirectory {
						leftovers = append(leftovers, entry.Entry)
					} else {
						hidden = append(hidden, entry.Entry)
					}
					continue
				}
				if _, hasMetadata := entry.Entry.Extended[ExtendedKeyMetadata]; hasMetadata || !entry.Entry.IsDirectory || entry.Entry.IsDirectoryKeyObject() {
					hasChildren = true
					if hasMetadata && isUnfinishedCreate(entry.Entry.Extended) {
						unfinishedNamespace = entry.Entry.Name
					}
					break
				}
				leftovers = append(leftovers, entry.Entry)
			}
			if !hasMore {
				break
			}
		}

		// Looked at after the scan, not during it, so a bucket that still has a
		// namespace answers at once instead of walking the leftovers first. The
		// first directory holding a file settles it.
		if hasChildren {
			return nil
		}
		// A stage-create that was never committed holds nothing once it expired.
		if err := removeExpiredStages(r.Context(), client, bucketName); err != nil {
			return err
		}
		for _, leftover := range leftovers {
			holdsFiles, err := DirHoldsFiles(r.Context(), client, path.Join(bucketPath, leftover.Name), time.Time{})
			if err != nil {
				return err
			}
			if holdsFiles {
				heldDir = leftover.Name
				break
			}
		}

		return nil
	})

	if err != nil {
		if errors.Is(err, filer_pb.ErrNotFound) {
			h.writeError(w, http.StatusNotFound, ErrCodeNoSuchBucket, fmt.Sprintf("table bucket %s not found", bucketName))
		} else if isAuthError(err) {
			h.writeError(w, http.StatusNotFound, ErrCodeNoSuchBucket, fmt.Sprintf("table bucket %s not found", bucketName))
		} else if errors.Is(err, ErrConcurrentUpdate) {
			h.writeError(w, http.StatusConflict, ErrCodeConflict, "table bucket changed during delete, retry the request")
		} else {
			h.writeError(w, http.StatusInternalServerError, ErrCodeInternalError, fmt.Sprintf("failed to delete table bucket: %v", err))
		}
		return err
	}

	if hasChildren {
		message := "table bucket is not empty"
		if unfinishedNamespace != "" {
			// Listings hide it, so name it: creating it again finishes it.
			message = fmt.Sprintf("table bucket is not empty: namespace %s has an unfinished create", unfinishedNamespace)
		}
		h.writeError(w, http.StatusConflict, ErrCodeBucketNotEmpty, message)
		return fmt.Errorf("bucket not empty")
	}

	// Nothing in the bucket is a namespace, but data sits under a directory a
	// deleted namespace left. Deleting the bucket would take it, so it stays.
	if heldDir != "" {
		h.writeError(w, http.StatusConflict, ErrCodeBucketNotEmpty, fmt.Sprintf("table bucket is not empty: directory %s still holds files", heldDir))
		return fmt.Errorf("bucket not empty: directory %s still holds files", heldDir)
	}

	// Delete the bucket
	err = filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		// One locked hidden file refuses the delete before anything else goes.
		for _, file := range hidden {
			if err := CheckNoObjectLock(r.Context(), client, path.Join(bucketPath, file.Name), nil); err != nil {
				return err
			}
		}
		// Drop the leaf entry first, so it does not outlive the directory.
		if tableObjErr := h.deleteEntryIfExists(r.Context(), client, GetTableObjectBucketPath(bucketName)); tableObjErr != nil {
			glog.V(1).Infof("failed to delete table object for %s: %v", bucketName, tableObjErr)
		}
		// No delete here is recursive. A file written since the scan makes the
		// filer refuse the delete that would have taken it: each leftover goes
		// only if it is still the bare directory the scan saw and holds no file or
		// catalog record, each hidden file only if it is unchanged and no key was
		// written under it, and the bucket only if nothing is left in it.
		for _, leftover := range leftovers {
			if err := h.removeEmptyTree(r.Context(), client, path.Join(bucketPath, leftover.Name), leftover); err != nil {
				return err
			}
		}
		for _, file := range hidden {
			if err := h.deleteEmptyDirectoryIfMatches(r.Context(), client, path.Join(bucketPath, file.Name), file); err != nil {
				return err
			}
		}
		// The bucket is the directory, so a refused delete leaves it in place
		// and the caller must hear about it.
		return h.deleteEmptyDirectoryIfMatches(r.Context(), client, bucketPath, &filer_pb.Entry{Extended: bucketClaimed})
	})

	if err != nil {
		if errors.Is(err, errDirNotEmpty) {
			h.writeError(w, http.StatusConflict, ErrCodeBucketNotEmpty, "table bucket is not empty")
		} else if errors.Is(err, ErrObjectLocked) {
			h.writeError(w, http.StatusConflict, ErrCodeBucketNotEmpty, err.Error())
		} else if errors.Is(err, ErrConcurrentUpdate) {
			h.writeError(w, http.StatusConflict, ErrCodeConflict, "table bucket changed during delete, retry the request")
		} else {
			h.writeError(w, http.StatusInternalServerError, ErrCodeInternalError, "failed to delete table bucket")
		}
		return err
	}
	bucketClaim = ""
	if h.bucketDeleted != nil {
		h.bucketDeleted(bucketName)
	}

	h.writeJSON(w, http.StatusOK, nil)
	return nil
}
