package s3api

// This file contains the core S3 versioning operations.
// Version ID format handling is in s3api_version_id.go

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"path"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/google/uuid"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	s3_constants "github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3lifecycle"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// ErrDeleteMarker is returned when the latest version is a delete marker (expected condition)
var ErrDeleteMarker = errors.New("latest version is a delete marker")

func isDeleteMarkerEntry(entry *filer_pb.Entry) bool {
	return entry != nil && string(entry.Extended[s3_constants.ExtDeleteMarkerKey]) == "true"
}

// clearCachedVersionMetadata clears only the version metadata fields (not ID/filename).
// Used by setCachedListMetadata to prevent stale values when updating.
func clearCachedVersionMetadata(extended map[string][]byte) {
	delete(extended, s3_constants.ExtLatestVersionSizeKey)
	delete(extended, s3_constants.ExtLatestVersionMtimeKey)
	delete(extended, s3_constants.ExtLatestVersionETagKey)
	delete(extended, s3_constants.ExtLatestVersionOwnerKey)
	delete(extended, s3_constants.ExtLatestVersionIsDeleteMarker)
	delete(extended, s3_constants.ExtLatestVersionStorageClassKey)
}

// markVersionNoncurrent stamps ExtNoncurrentSinceNsKey on the named entry
// inside .versions/. Called when a PUT or delete-marker demotes that entry
// from current to noncurrent so the s3 lifecycle engine can compute
// NoncurrentDays due time directly from the stamp instead of deriving it
// from the next-newer sibling's mtime. demotionNs is captured once per
// demotion event by the caller (typically time.Now().UnixNano()) and
// passed in so concurrent demotions on the same object don't race for
// a wall-clock read inside the helper.
//
// Idempotent on retries: if the key is already present, it is overwritten
// with the new value. Out-of-order overwrites are bounded by the caller's
// single-timestamp-per-event contract.
func (s3a *S3ApiServer) markVersionNoncurrent(bucketDir, versionsObjectPath, fileName string, demotionNs int64) {
	if !s3_constants.IsValidPathSegment(fileName) || demotionNs <= 0 {
		return
	}
	versionsDir := bucketDir + "/" + versionsObjectPath
	// Sent through the current filer, where the caller moves the pointer next: it
	// has the owner's stamp by the time it answers.
	exists := clause(filer_pb.WriteCondition_IF_EXISTS)
	stamp := &filer_pb.ObjectMutation{
		Type:        filer_pb.ObjectMutation_PATCH_EXTENDED,
		Directory:   versionsDir,
		Name:        fileName,
		SetExtended: map[string][]byte{s3_constants.ExtNoncurrentSinceNsKey: []byte(strconv.FormatInt(demotionNs, 10))},
	}
	_, err := s3a.patchVersionFile("", exists, stamp)
	if status.Code(err) == codes.FailedPrecondition {
		// The owner may not have the version yet: stamp it on the current filer.
		_, err = patchAnswer(s3a.objectTxnOnFiler(context.Background(), "", &filer_pb.ObjectTransactionRequest{
			LockKey:   versionsDir + "/" + fileName,
			Condition: exists,
			Mutations: []*filer_pb.ObjectMutation{stamp},
		}))
	}
	if err != nil {
		glog.V(2).Infof("markVersionNoncurrent: update %s/%s: %v", versionsDir, fileName, err)
	}
}

// clearVersionNoncurrent drops the NoncurrentSinceNs a version made current
// again kept from its earlier noncurrent period, so a later demotion that misses
// the re-stamp does not age it from that old time. The write holds only while the
// entry is unchanged, so it cannot roll back a concurrent update such as a
// tagging write; it then reads again. Best-effort.
func (s3a *S3ApiServer) clearVersionNoncurrent(versionsDir, fileName string) {
	for attempt := 0; attempt < 3; attempt++ {
		entry, err := s3a.getEntry(versionsDir, fileName)
		if err != nil {
			return
		}
		if _, stale := entry.Extended[s3_constants.ExtNoncurrentSinceNsKey]; !stale {
			return
		}
		cleared := proto.Clone(entry).(*filer_pb.Entry)
		delete(cleared.Extended, s3_constants.ExtNoncurrentSinceNsKey)
		_, err = s3a.patchVersionFile("", entryUnchanged(entry), extendedPatch(versionsDir, entry, cleared))
		if status.Code(err) != codes.FailedPrecondition {
			if err != nil {
				glog.V(1).Infof("clearVersionNoncurrent: update %s/%s: %v", versionsDir, fileName, err)
			}
			return
		}
	}
}

// setCachedListMetadata caches list metadata in the .versions directory entry for single-scan efficiency
func setCachedListMetadata(versionsEntry, versionEntry *filer_pb.Entry) {
	if versionEntry == nil || versionsEntry == nil {
		return
	}
	if versionsEntry.Extended == nil {
		versionsEntry.Extended = make(map[string][]byte)
	}

	// Clear old cached metadata to prevent stale values
	// Note: We don't use clearCachedListMetadata here because it also clears
	// ExtLatestVersionIdKey and ExtLatestVersionFileNameKey, which are set by the caller
	clearCachedVersionMetadata(versionsEntry.Extended)

	// Size and Mtime
	if versionEntry.Attributes != nil {
		versionsEntry.Extended[s3_constants.ExtLatestVersionSizeKey] = []byte(strconv.FormatUint(versionEntry.Attributes.FileSize, 10))
		versionsEntry.Extended[s3_constants.ExtLatestVersionMtimeKey] = []byte(strconv.FormatInt(versionEntry.Attributes.Mtime, 10))
	}

	// ETag, Owner, DeleteMarker from Extended
	if versionEntry.Extended != nil {
		if etag, ok := versionEntry.Extended[s3_constants.ExtETagKey]; ok {
			versionsEntry.Extended[s3_constants.ExtLatestVersionETagKey] = etag
		}
		if owner, ok := versionEntry.Extended[s3_constants.ExtAmzOwnerKey]; ok {
			versionsEntry.Extended[s3_constants.ExtLatestVersionOwnerKey] = owner
		}
		if storageClass, ok := versionEntry.Extended[s3_constants.AmzStorageClass]; ok {
			versionsEntry.Extended[s3_constants.ExtLatestVersionStorageClassKey] = storageClass
		}
		if deleteMarker, ok := versionEntry.Extended[s3_constants.ExtDeleteMarkerKey]; ok {
			versionsEntry.Extended[s3_constants.ExtLatestVersionIsDeleteMarker] = deleteMarker
		} else {
			versionsEntry.Extended[s3_constants.ExtLatestVersionIsDeleteMarker] = []byte("false")
		}
	}
}

// S3ListObjectVersionsResult - Custom struct for S3 list-object-versions response.
// This avoids conflicts with the XSD generated ListVersionsResult struct.
//
// The Entries slice holds Version, DeleteMarker, and CommonPrefix items in their
// correct interleaved sort order (by key ascending, then newest version first).
// Each entry uses a per-element MarshalXML to output the correct XML element name.
// This ensures the XML output matches the S3 API contract where these elements
// are interleaved in sort order, not grouped by type.
type S3ListObjectVersionsResult struct {
	XMLName xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ ListVersionsResult"`

	Name                string `xml:"Name"`
	Prefix              string `xml:"Prefix,omitempty"`
	KeyMarker           string `xml:"KeyMarker,omitempty"`
	VersionIdMarker     string `xml:"VersionIdMarker,omitempty"`
	NextKeyMarker       string `xml:"NextKeyMarker,omitempty"`
	NextVersionIdMarker string `xml:"NextVersionIdMarker,omitempty"`
	MaxKeys             int    `xml:"MaxKeys"`
	Delimiter           string `xml:"Delimiter,omitempty"`
	IsTruncated         bool   `xml:"IsTruncated"`

	// Entries holds all versions, delete markers, and common prefixes in their
	// correct interleaved sort order. Each entry's MarshalXML outputs the correct
	// XML element name (<Version>, <DeleteMarker>, or <CommonPrefixes>).
	// MarshalXML on each entry overrides the element name to <Version>,
	// <DeleteMarker>, or <CommonPrefixes> as appropriate.
	Entries []VersionListEntry `xml:",omitempty"`

	EncodingType string `xml:"EncodingType,omitempty"`
}

// VersionListEntry represents a single item in the ListObjectVersions response.
// It wraps either a VersionEntry, DeleteMarkerEntry, or PrefixEntry and outputs
// the correct XML element name via custom MarshalXML.
type VersionListEntry struct {
	Version      *VersionEntry
	DeleteMarker *DeleteMarkerEntry
	Prefix       *PrefixEntry
}

// MarshalXML outputs the entry as <Version>, <DeleteMarker>, or <CommonPrefixes>
// depending on which field is populated. Exactly one field must be set.
func (e VersionListEntry) MarshalXML(enc *xml.Encoder, start xml.StartElement) error {
	var (
		value any
		name  string
		count int
	)
	if e.DeleteMarker != nil {
		value = e.DeleteMarker
		name = "DeleteMarker"
		count++
	}
	if e.Prefix != nil {
		value = e.Prefix
		name = "CommonPrefixes"
		count++
	}
	if e.Version != nil {
		value = e.Version
		name = "Version"
		count++
	}
	if count != 1 {
		return fmt.Errorf("VersionListEntry must have exactly one of DeleteMarker, Prefix, or Version set (got %d)", count)
	}
	start.Name.Local = name
	return enc.EncodeElement(value, start)
}

// ObjectVersion represents a version of an S3 object
// Note: We intentionally do not store the full filer_pb.Entry here to avoid
// retaining large Chunks arrays in memory during list operations.
type ObjectVersion struct {
	VersionId      string
	IsLatest       bool
	IsDeleteMarker bool
	LastModified   time.Time
	ETag           string
	Size           int64
	OwnerID        string // Owner ID extracted from entry metadata
	StorageClass   string
}

// errLatestVersionChanged reports a delete marker refused by its latestGuard, or a
// latest version that another write moved while it was looked up.
var errLatestVersionChanged = errors.New("latest version changed")

// createDeleteMarker creates a delete marker for versioned delete operations,
// returning its version id and the filer's stamp of the routed commit, 0 off
// the owner.
func (s3a *S3ApiServer) createDeleteMarker(bucket, object string) (string, int64, error) {
	return s3a.createDeleteMarkerIf(bucket, object, nil, nil)
}

// createDeleteMarkerIf is createDeleteMarker whose routed commit also requires
// latestGuard to hold on the .versions directory entry, or ifMatch on the
// object's current version. The unrouted path has no transaction to check
// either in and writes unconditionally.
func (s3a *S3ApiServer) createDeleteMarkerIf(bucket, object string, latestGuard, ifMatch *filer_pb.WriteCondition) (string, int64, error) {
	// Clean up the object path first
	cleanObject := strings.TrimPrefix(object, "/")

	// Check if .versions directory exists to determine format
	useInvertedFormat, formatErr := s3a.getVersionIdFormat(bucket, cleanObject)
	if formatErr != nil {
		return "", 0, formatErr
	}
	versionId := generateVersionId(useInvertedFormat)

	glog.V(2).Infof("createDeleteMarker: creating delete marker %s for %s/%s (inverted=%v)", versionId, bucket, object, useInvertedFormat)

	// Create the version file name for the delete marker
	versionFileName := s3a.getVersionFileName(versionId)

	// Store delete marker in the .versions directory
	bucketDir := s3a.bucketDir(bucket)
	versionsDir := bucketDir + "/" + cleanObject + s3_constants.VersionsFolder

	deleteMarkerMtime := time.Now().Unix()
	deleteMarkerExtended := map[string][]byte{
		s3_constants.ExtVersionIdKey:    []byte(versionId),
		s3_constants.ExtDeleteMarkerKey: []byte("true"),
	}

	// On the owner filer the marker and the pointer flip commit in one
	// transaction; RECOMPUTE_LATEST picks the marker as the new latest.
	if owner := s3a.objectWriteOwner(bucket, cleanObject); owner != "" {
		deleteMarkerEntry := &filer_pb.Entry{
			Name: versionFileName,
			Attributes: &filer_pb.FuseAttributes{
				Mtime:    deleteMarkerMtime,
				Crtime:   deleteMarkerMtime,
				FileMode: uint32(0770),
				Uid:      filer_pb.OS_UID,
				Gid:      filer_pb.OS_GID,
			},
			Extended: deleteMarkerExtended,
		}
		logTsNs, code := s3a.routedVersionedFinalize(owner, bucket, cleanObject, useInvertedFormat, deleteMarkerEntry, latestGuard, ifMatch)
		if code == s3err.ErrPreconditionFailed {
			return "", 0, errLatestVersionChanged
		}
		if code == s3err.ErrNoSuchBucket {
			return "", 0, fmt.Errorf("createDeleteMarker: %s/%s: %w", bucket, object, filer_pb.ErrBucketDeleted)
		}
		if code != s3err.ErrNone {
			return "", 0, fmt.Errorf("createDeleteMarker: routed finalize failed for %s/%s: code %d", bucket, object, code)
		}
		glog.V(2).Infof("createDeleteMarker: successfully created delete marker %s for %s/%s", versionId, bucket, object)
		return versionId, logTsNs, nil
	}

	err := s3a.mkFile(context.Background(), versionsDir, versionFileName, nil, func(entry *filer_pb.Entry) {
		entry.IsDirectory = false
		if entry.Attributes == nil {
			entry.Attributes = &filer_pb.FuseAttributes{}
		}
		entry.Attributes.Mtime = deleteMarkerMtime
		if entry.Extended == nil {
			entry.Extended = make(map[string][]byte)
		}
		for k, v := range deleteMarkerExtended {
			entry.Extended[k] = v
		}
	})
	if err != nil {
		return "", 0, fmt.Errorf("failed to create delete marker in .versions directory: %w", err)
	}

	// Update the .versions directory metadata to indicate this delete marker is the latest version
	// Pass deleteMarkerEntry to cache its metadata for single-scan list efficiency
	deleteMarkerEntry := &filer_pb.Entry{
		Name:        versionFileName,
		IsDirectory: false,
		Attributes: &filer_pb.FuseAttributes{
			Mtime: deleteMarkerMtime,
		},
		Extended: deleteMarkerExtended,
	}
	if err = s3a.updateLatestVersionInDirectory(context.Background(), bucket, cleanObject, versionId, versionFileName, deleteMarkerEntry); err != nil {
		glog.Errorf("createDeleteMarker: failed to update latest version in directory: %v", err)
		return "", 0, fmt.Errorf("failed to update latest version in directory: %w", err)
	}

	glog.V(2).Infof("createDeleteMarker: successfully created delete marker %s for %s/%s", versionId, bucket, object)
	return versionId, 0, nil
}

// createNullDeleteMarker records a suspended-versioning delete as a single "null"
// delete marker. Unlike createDeleteMarker (enabled versioning, where each delete is
// a distinct historical marker), a suspended delete overwrites the null version per
// the S3 spec, so this reuses the "null" version id and its fixed file name (v_null):
// repeated suspended deletes collapse onto one marker instead of accumulating, and a
// later suspended PUT removes it via putSuspendedVersioningObject's null-version
// cleanup. The latest-version pointer is set explicitly (not recomputed) because
// "null" does not sort as the newest version id.
func (s3a *S3ApiServer) createNullDeleteMarker(bucket, object string) error {
	cleanObject := strings.TrimPrefix(object, "/")
	bucketDir := s3a.bucketDir(bucket)
	versionsDir := bucketDir + "/" + cleanObject + s3_constants.VersionsFolder
	versionFileName := s3a.getVersionFileName("null")

	mtime := time.Now().Unix()
	markerExtended := map[string][]byte{
		s3_constants.ExtVersionIdKey:    []byte("null"),
		s3_constants.ExtDeleteMarkerKey: []byte("true"),
	}

	if err := s3a.mkFile(context.Background(), versionsDir, versionFileName, nil, func(entry *filer_pb.Entry) {
		entry.IsDirectory = false
		if entry.Attributes == nil {
			entry.Attributes = &filer_pb.FuseAttributes{}
		}
		entry.Attributes.Mtime = mtime
		if entry.Extended == nil {
			entry.Extended = make(map[string][]byte)
		}
		for k, v := range markerExtended {
			entry.Extended[k] = v
		}
	}); err != nil {
		return fmt.Errorf("failed to create null delete marker in .versions directory: %w", err)
	}

	markerEntry := &filer_pb.Entry{
		Name:        versionFileName,
		IsDirectory: false,
		Attributes:  &filer_pb.FuseAttributes{Mtime: mtime},
		Extended:    markerExtended,
	}
	if err := s3a.updateLatestVersionInDirectory(context.Background(), bucket, cleanObject, "null", versionFileName, markerEntry); err != nil {
		return fmt.Errorf("failed to point latest at null delete marker for %s/%s: %w", bucket, object, err)
	}

	glog.V(2).Infof("createNullDeleteMarker: recorded null delete marker for %s/%s", bucket, object)
	return nil
}

// nullDeleteMarkerEntry returns the suspended-versioning "null" delete marker
// stored under .versions, or nil when the object has none.
// getSpecificObjectVersion only checks the plain path for "null", so callers
// that must answer a marker named by versionId consult this on a miss. Lookup
// failures other than not found propagate: a masked read error would answer
// a live filer hiccup as a deleted version.
func (s3a *S3ApiServer) nullDeleteMarkerEntry(bucket, object string) (*filer_pb.Entry, error) {
	entry, err := s3a.getObjectScopedEntryRoutedByKey(bucket, s3_constants.NormalizeObjectKey(object), s3a.getVersionedObjectDir(bucket, s3_constants.NormalizeObjectKey(object)), s3a.getVersionFileName("null"))
	if err != nil {
		if errors.Is(err, filer_pb.ErrNotFound) {
			return nil, nil
		}
		return nil, err
	}
	if entry == nil || string(entry.Extended[s3_constants.ExtDeleteMarkerKey]) != "true" {
		return nil, nil
	}
	return entry, nil
}

// versionMissCode answers a failed object lookup: NoSuchVersion when the
// request named a version that does not exist, NoSuchKey when it named none, and
// a server error when the lookup did not tell.
func (s3a *S3ApiServer) versionMissCode(bucket, object, versionId string, err error) s3err.ErrorCode {
	if !isObjectEntryMiss(err) {
		return classifyCopySourceError(nil, err)
	}
	if versionId == "" || errors.Is(err, ErrDeleteMarker) {
		return s3err.ErrNoSuchKey
	}
	// A null delete marker is filed apart from the null version.
	if versionId == "null" {
		marker, markerErr := s3a.nullDeleteMarkerEntry(bucket, object)
		if markerErr != nil {
			return failedLookupCode(markerErr)
		}
		if marker != nil {
			return s3err.ErrNoSuchKey
		}
	}
	return s3err.ErrNoSuchVersion
}

// versionListItem represents an item in the unified version/prefix list
type versionListItem struct {
	key         string
	versionId   string
	isPrefix    bool
	versionData interface{} // *VersionEntry or *DeleteMarkerEntry
}

// listObjectVersions lists all versions of an object
func (s3a *S3ApiServer) listObjectVersions(bucket, prefix, keyMarker, versionIdMarker, delimiter string, maxKeys int) (*S3ListObjectVersionsResult, error) {
	// S3 API limits max-keys to 1000
	if maxKeys > 1000 {
		maxKeys = 1000
	}
	// max-keys=0 asks for an empty, non-truncated page; no need to scan the bucket
	if maxKeys <= 0 {
		return s3a.splitIntoResult(nil, bucket, prefix, keyMarker, versionIdMarker, delimiter, 0, false, "", ""), nil
	}
	// Pre-allocate with capacity for maxKeys+1 to reduce reallocations
	// The extra 1 is for truncation detection
	allVersions := make([]interface{}, 0, maxKeys+1)

	glog.V(1).Infof("listObjectVersions: listing versions for bucket %s, prefix '%s', keyMarker '%s', versionIdMarker '%s'", bucket, prefix, keyMarker, versionIdMarker)

	// Track objects that have been processed to avoid duplicates
	processedObjects := make(map[string]bool)

	// Track version IDs globally to prevent duplicates throughout the listing
	seenVersionIds := make(map[string]bool)

	// Map to track common prefixes (deduplicated)
	commonPrefixes := make(map[string]bool)

	// Recursively find all .versions directories in the bucket
	// Pass keyMarker and versionIdMarker to enable efficient pagination (skip entries before marker)
	bucketPath := s3a.bucketDir(bucket)

	// Memory optimization: limit collection to maxKeys+1 versions, extended past
	// entry names that can still resolve to keys sorting into the page.
	maxCollect := maxKeys + 1 // +1 to detect truncation
	err := s3a.findVersionsRecursively(bucketPath, "", &allVersions, processedObjects, seenVersionIds, bucket, prefix, keyMarker, versionIdMarker, delimiter, commonPrefixes, maxCollect)
	if err != nil {
		glog.Errorf("listObjectVersions: findVersionsRecursively failed: %v", err)
		return nil, err
	}

	clear(processedObjects)
	clear(seenVersionIds)

	// Combine versions and prefixes into a single sorted list
	combinedList := s3a.buildSortedCombinedList(allVersions, commonPrefixes)
	glog.V(1).Infof("listObjectVersions: collected %d combined items (versions+prefixes)", len(combinedList))

	// Apply MaxKeys truncation and determine pagination markers
	truncatedList, nextKeyMarker, nextVersionIdMarker, isTruncated := s3a.truncateAndSetMarkers(combinedList, maxKeys)
	glog.V(1).Infof("listObjectVersions: after truncation - %d items (truncated: %v)", len(truncatedList), isTruncated)

	// Build the final response by splitting items back into their respective fields
	result := s3a.splitIntoResult(truncatedList, bucket, prefix, keyMarker, versionIdMarker, delimiter, maxKeys, isTruncated, nextKeyMarker, nextVersionIdMarker)
	glog.V(1).Infof("listObjectVersions: final result - %d entries", len(result.Entries))

	return result, nil
}

// buildSortedCombinedList merges versions and common prefixes into a single list
// sorted lexicographically by key, with versions preceding prefixes for the same key.
func (s3a *S3ApiServer) buildSortedCombinedList(allVersions []interface{}, commonPrefixes map[string]bool) []versionListItem {
	combinedList := make([]versionListItem, 0, len(allVersions)+len(commonPrefixes))

	// Add versions
	for _, version := range allVersions {
		var key, versionId string
		switch v := version.(type) {
		case *VersionEntry:
			key = v.Key
			versionId = v.VersionId
		case *DeleteMarkerEntry:
			key = v.Key
			versionId = v.VersionId
		}
		combinedList = append(combinedList, versionListItem{
			key:         key,
			versionId:   versionId,
			isPrefix:    false,
			versionData: version,
		})
	}

	// Add common prefixes
	for prefix := range commonPrefixes {
		combinedList = append(combinedList, versionListItem{
			key:      prefix,
			isPrefix: true,
		})
	}

	// Single sort for the entire combined list
	sort.Slice(combinedList, func(i, j int) bool {
		if combinedList[i].key != combinedList[j].key {
			return combinedList[i].key < combinedList[j].key
		}
		// For same key, versions come before prefixes
		if combinedList[i].isPrefix != combinedList[j].isPrefix {
			return !combinedList[i].isPrefix
		}
		// For same key with both being versions, sort by version ID (newest first)
		return compareVersionIds(combinedList[i].versionId, combinedList[j].versionId) < 0
	})

	return combinedList
}

// truncateAndSetMarkers applies MaxKeys limit and determines pagination markers
func (s3a *S3ApiServer) truncateAndSetMarkers(combinedList []versionListItem, maxKeys int) (truncated []versionListItem, nextKeyMarker, nextVersionIdMarker string, isTruncated bool) {
	isTruncated = len(combinedList) > maxKeys
	if isTruncated && maxKeys > 0 {
		// Set markers from the last item we'll return
		lastItem := combinedList[maxKeys-1]
		nextKeyMarker = lastItem.key
		if !lastItem.isPrefix {
			nextVersionIdMarker = lastItem.versionId
		}
		// Truncate the list
		combinedList = combinedList[:maxKeys]
	}
	return combinedList, nextKeyMarker, nextVersionIdMarker, isTruncated
}

// encodeURL applies encoding-type=url to every key-bearing field, the form
// ListObjects uses for its keys; clients decode them once.
func (result *S3ListObjectVersionsResult) encodeURL() {
	result.EncodingType = s3.EncodingTypeUrl
	result.Prefix = urlPathEscape(result.Prefix)
	result.Delimiter = urlPathEscape(result.Delimiter)
	result.KeyMarker = urlPathEscape(result.KeyMarker)
	result.NextKeyMarker = urlPathEscape(result.NextKeyMarker)
	for _, e := range result.Entries {
		switch {
		case e.Version != nil:
			e.Version.Key = urlPathEscape(e.Version.Key)
		case e.DeleteMarker != nil:
			e.DeleteMarker.Key = urlPathEscape(e.DeleteMarker.Key)
		case e.Prefix != nil:
			e.Prefix.Prefix = urlPathEscape(e.Prefix.Prefix)
		}
	}
}

// splitIntoResult builds the final S3ListObjectVersionsResult from the combined list.
// It populates a single Entries slice that preserves the interleaved sort order.
func (s3a *S3ApiServer) splitIntoResult(combinedList []versionListItem, bucket, prefix, keyMarker, versionIdMarker, delimiter string, maxKeys int, isTruncated bool, nextKeyMarker, nextVersionIdMarker string) *S3ListObjectVersionsResult {
	result := &S3ListObjectVersionsResult{
		Name:                bucket,
		Prefix:              prefix,
		KeyMarker:           encodeListContinuationToken(keyMarker),
		VersionIdMarker:     versionIdMarker,
		MaxKeys:             maxKeys,
		Delimiter:           delimiter,
		IsTruncated:         isTruncated,
		NextKeyMarker:       encodeListContinuationToken(nextKeyMarker),
		NextVersionIdMarker: nextVersionIdMarker,
		Entries:             make([]VersionListEntry, 0, len(combinedList)),
	}

	for _, item := range combinedList {
		if item.isPrefix {
			result.Entries = append(result.Entries, VersionListEntry{
				Prefix: &PrefixEntry{Prefix: item.key},
			})
		} else {
			switch v := item.versionData.(type) {
			case *VersionEntry:
				result.Entries = append(result.Entries, VersionListEntry{Version: v})
			case *DeleteMarkerEntry:
				result.Entries = append(result.Entries, VersionListEntry{DeleteMarker: v})
			}
		}
	}
	return result
}

// versionCollector holds state for collecting object versions during recursive traversal
type versionCollector struct {
	s3a              *S3ApiServer
	list             entryLister
	getEntry         func(parentDirectoryPath, entryName string) (entry *filer_pb.Entry, err error)
	bucket           string
	prefix           string
	keyMarker        string
	versionIdMarker  string
	maxCollect       int
	allVersions      *[]interface{}
	processedObjects map[string]bool
	seenVersionIds   map[string]bool
	delimiter        string
	commonPrefixes   map[string]bool
	maxKey           string
	// directoryMarkers has the listed null version of each key "<dir>/" and the
	// directory's entry, until the walk meets the .versions folder of the key.
	directoryMarkers map[string]listedDirectoryMarker
	// unversioned marks a listing of a bucket that never had versioning.
	unversioned bool
	// prefetch reads the folders of a page ahead of the walk, which enters them
	// one at a time. nil: each folder is listed when the walk gets there.
	prefetch      *listPrefetcher
	prefetchFiler pb.ServerAddress
}

type listedDirectoryMarker struct {
	directory *filer_pb.Entry
	version   *VersionEntry
}

// readAhead returns the prefetcher while its filer is the one the walk's own
// listings use. They fail over and leave a filer: the prefetcher stops then, and
// nothing waits for it for the rest of the walk, also if they come back.
func (vc *versionCollector) readAhead() *listPrefetcher {
	if vc.prefetch != nil && vc.s3a.getFilerAddress() != vc.prefetchFiler {
		vc.prefetch.close()
		vc.prefetch = nil
	}
	return vc.prefetch
}

// descends reports whether the walk lists a folder: any that holds versions, and
// the others unless a delimiter rolls them up, which it mostly does.
func (vc *versionCollector) descends(entry *filer_pb.Entry) bool {
	return entry.IsDirectory && (vc.delimiter == "" || isHistoryFolder(entry, vc.unversioned)) &&
		!strings.HasPrefix(entry.Name, s3_constants.MultipartUploadsFolder)
}

// versionsFolderKey is the key a walked folder holds the versions of, or the
// folder with a trailing slash.
func versionsFolderKey(folder string) string {
	if key, ok := strings.CutSuffix(folder, s3_constants.VersionsFolder); ok {
		return key
	}
	return folder + "/"
}

// listFolder lists a folder from its start or after startFrom.
func (vc *versionCollector) listFolder(dir, prefix, startFrom string, inclusive bool, limit uint32) (entries []*filer_pb.Entry, isLast bool, err error) {
	request := &filer_pb.ListEntriesRequest{Directory: dir, Prefix: prefix, StartFromFileName: startFrom, Limit: limit}
	if entries, limit, ok := vc.readAhead().take(request); ok {
		return entries, uint32(len(entries)) < limit, nil
	}
	return vc.list(dir, prefix, startFrom, inclusive, limit)
}

// isFull returns true if we've collected enough versions
func (vc *versionCollector) isFull() bool {
	if vc.maxCollect <= 0 {
		return false
	}
	currentCount := len(*vc.allVersions)
	if vc.commonPrefixes != nil {
		currentCount += len(vc.commonPrefixes)
	}
	return currentCount >= vc.maxCollect
}

// recordKey tracks the largest key collected so far, so collectVersions can
// tell when an entry name still pending can resolve to a key that sorts into
// the collected page.
func (vc *versionCollector) recordKey(key string) {
	if key > vc.maxKey {
		vc.maxKey = key
	}
}

// nameCeiling returns the largest directory-entry name that can still resolve
// to a key at or below key. Name order is not key order: "a.copy.versions"
// sorts before "a.versions" while key "a.copy" sorts after "a", so the names
// that map to keys <= key reach past key+".versions" - every prefix of key can
// host a .versions directory whose name is the real ceiling.
func nameCeiling(key string) string {
	ceiling := key + s3_constants.VersionsFolder
	for i := 0; i < len(key); i++ {
		if n := key[:i] + s3_constants.VersionsFolder; n > ceiling {
			ceiling = n
		}
	}
	return ceiling
}

// collectBound returns the largest entry name under relativePath that can still
// resolve to a key at or below maxKey, and whether the walk may stop past it.
// The bound is absent when nothing was collected yet, or when every key under
// relativePath already sorts below maxKey and the whole subtree must be read.
func (vc *versionCollector) collectBound(relativePath string) (string, bool) {
	if vc.maxKey == "" {
		return "", false
	}
	if relativePath == "" {
		return nameCeiling(vc.maxKey), true
	}
	if rel, ok := strings.CutPrefix(vc.maxKey, relativePath+"/"); ok {
		return nameCeiling(rel), true
	}
	return "", vc.maxKey < relativePath+"/"
}

// mayCollect reports whether entry name under relativePath can still resolve
// to a key that sorts into the collected page; once the collector is full and
// the name is past the bound, every later name can only produce keys above it.
func (vc *versionCollector) mayCollect(relativePath, name string) bool {
	if !vc.isFull() {
		return true
	}
	bound, bounded := vc.collectBound(relativePath)
	return !bounded || name <= bound
}

// matchesPrefixFilter checks if an entry path matches the prefix filter
func (vc *versionCollector) matchesPrefixFilter(entryPath string, isDirectory bool) bool {
	if vc.prefix == "" {
		return true
	}

	// Entry matches if its path starts with the prefix
	isMatch := strings.HasPrefix(entryPath, vc.prefix)
	if !isMatch && isDirectory {
		// Directory might match with trailing slash
		isMatch = strings.HasPrefix(entryPath+"/", vc.prefix)
	}

	// For directories, also check if we need to descend (prefix is deeper)
	canDescend := isDirectory && strings.HasPrefix(vc.prefix, entryPath)

	return isMatch || canDescend
}

// computeStartFrom extracts the first path component from keyMarker that applies
// to the given directory level (relativePath), allowing the directory listing to
// skip directly to the marker position instead of scanning from the beginning.
// Returns ("", false) when no optimization is possible.
func (vc *versionCollector) computeStartFrom(relativePath string) (startFrom string, inclusive bool) {
	if vc.keyMarker == "" {
		return "", false
	}

	var remainder string
	if relativePath == "" {
		remainder = vc.keyMarker
	} else if strings.HasPrefix(vc.keyMarker, relativePath+"/") {
		remainder = vc.keyMarker[len(relativePath)+1:]
	} else {
		return "", false
	}

	if remainder == "" {
		return "", false
	}

	// A sibling directory that is a prefix of the marker up to a byte below '0'
	// still holds keys that sort after it - "d" for marker "d.x" contains "d/*".
	// Resuming at the marker's name would skip those keys, so the walk resumes
	// at the earliest such prefix instead.
	for i := 1; i < len(remainder); i++ {
		if remainder[i] < '0' {
			return remainder[:i], true
		}
	}
	return remainder, true
}

// computeListPrefix returns the name prefix that every entry of the directory
// at relativePath must carry to be relevant to vc.prefix: the next path
// component of the requested prefix under that directory. Pushing it into the
// filer listing stops unrelated siblings from being transferred and scanned at
// every level on the way down to the prefix. A name can hold no slash, so a
// directory whose name does not start with this component cannot contain a
// matching key, and a file whose name does not start with it cannot be one.
// Inside the prefix zone (and without a prefix) it returns "" - no constraint.
func (vc *versionCollector) computeListPrefix(relativePath string) string {
	if vc.prefix == "" {
		return ""
	}

	var remainder string
	if relativePath == "" {
		remainder = vc.prefix
	} else if strings.HasPrefix(vc.prefix, relativePath+"/") {
		remainder = vc.prefix[len(relativePath)+1:]
	} else {
		// The walk only enters a directory that matches the prefix or can
		// descend toward it; one the prefix does not extend into means the
		// whole directory is inside the prefix zone.
		return ""
	}

	if idx := strings.Index(remainder, "/"); idx >= 0 {
		return remainder[:idx]
	}
	return remainder
}

// shouldSkipObjectForMarker returns true if the object should be skipped based on keyMarker
func (vc *versionCollector) shouldSkipObjectForMarker(objectKey string) bool {
	if vc.keyMarker == "" {
		return false
	}
	return objectKey < vc.keyMarker
}

// shouldSkipVersionForMarker returns true if a version should be skipped based on markers
// For the keyMarker object, skip versions that are newer than or equal to versionIdMarker
// (these were already returned in previous pages).
// Handles both old (raw timestamp) and new (inverted timestamp) version ID formats.
func (vc *versionCollector) shouldSkipVersionForMarker(objectKey, versionId string) bool {
	if vc.keyMarker == "" || objectKey != vc.keyMarker {
		return false
	}
	// Object matches keyMarker - apply version filtering
	if vc.versionIdMarker == "" {
		// When a keyMarker is provided without a versionIdMarker, S3 pagination
		// starts after the keyMarker object. Returning true here ensures that
		// all versions of the keyMarker object are skipped.
		return true
	}
	// Skip versions that are newer than or equal to versionIdMarker
	// compareVersionIds returns negative if versionId is newer than marker
	// We skip if versionId is newer (negative) or equal (zero) to the marker
	cmp := compareVersionIds(versionId, vc.versionIdMarker)
	return cmp <= 0
}

// addVersion adds a version or delete marker to results
func (vc *versionCollector) addVersion(version *ObjectVersion, objectKey string) {
	vc.recordKey(objectKey)
	if version.IsDeleteMarker {
		deleteMarker := &DeleteMarkerEntry{
			Key:          objectKey,
			VersionId:    version.VersionId,
			IsLatest:     version.IsLatest,
			LastModified: version.LastModified,
			Owner:        vc.s3a.getObjectOwnerFromVersion(version),
		}
		*vc.allVersions = append(*vc.allVersions, deleteMarker)
	} else {
		versionEntry := &VersionEntry{
			Key:          objectKey,
			VersionId:    version.VersionId,
			IsLatest:     version.IsLatest,
			LastModified: version.LastModified,
			ETag:         version.ETag,
			Size:         version.Size,
			Owner:        vc.s3a.getObjectOwnerFromVersion(version),
			StorageClass: StorageClass(vc.s3a.getStorageClassFromExtended(entryExtended(version))),
		}
		*vc.allVersions = append(*vc.allVersions, versionEntry)
	}
}

// processVersionsDirectory handles a .versions directory entry, using the
// entry already fetched by the parent directory listing.
func (vc *versionCollector) processVersionsDirectory(entryPath string, versionsEntry *filer_pb.Entry) error {
	objectKey := strings.TrimSuffix(entryPath, s3_constants.VersionsFolder)
	normalizedObjectKey := s3_constants.NormalizeObjectKey(objectKey)

	// Mark as processed
	vc.processedObjects[objectKey] = true
	vc.processedObjects[normalizedObjectKey] = true

	// Skip objects before keyMarker
	if vc.shouldSkipObjectForMarker(normalizedObjectKey) {
		glog.V(4).Infof("processVersionsDirectory: skipping object %s (before keyMarker %s)", normalizedObjectKey, vc.keyMarker)
		return nil
	}

	glog.V(2).Infof("processVersionsDirectory: found object %s", normalizedObjectKey)

	versions, err := vc.getObjectVersionList(normalizedObjectKey, versionsEntry)
	if err != nil {
		if isFilerNotFound(err) {
			return nil // Removed between listing the parent and reading its versions.
		}
		return err
	}

	// The key "<dir>/" has its null version on the directory's entry, listed as the
	// latest. Only one of the two is.
	markerIsLatest := false
	if marker, listed := vc.directoryMarkers[normalizedObjectKey]; listed {
		markerIsLatest = !directoryKeyHoldsVersion(marker.directory, versionsEntry)
		marker.version.IsLatest = markerIsLatest
		delete(vc.directoryMarkers, normalizedObjectKey)
	}

	for _, version := range versions {
		version.IsLatest = version.IsLatest && !markerIsLatest
		versionKey := normalizedObjectKey + ":" + version.VersionId
		if vc.seenVersionIds[versionKey] {
			continue
		}

		// Skip versions that were already returned in previous pages
		if vc.shouldSkipVersionForMarker(normalizedObjectKey, version.VersionId) {
			continue
		}

		vc.seenVersionIds[versionKey] = true
		vc.addVersion(version, normalizedObjectKey)
	}

	return nil
}

// processExplicitDirectory handles an explicit S3 directory object
func (vc *versionCollector) processExplicitDirectory(entryPath string, entry *filer_pb.Entry) {
	directoryKey := entryPath
	if !strings.HasSuffix(directoryKey, "/") {
		directoryKey += "/"
	}

	// Only surface a directory key whose own key matches the prefix. Ancestor
	// markers (e.g. "Veeam/") get descended through to reach a deeper prefix but
	// don't match it themselves, so they must not appear as version entries -
	// this mirrors ListObjectsV2 and AWS, and stops clients like Veeam that
	// reject unexpected keys in a listing from aborting.
	if !strings.HasPrefix(directoryKey, vc.prefix) {
		return
	}

	// The null version sorts last of its key, so a page can end on another one.
	if vc.shouldSkipObjectForMarker(directoryKey) || vc.shouldSkipVersionForMarker(directoryKey, "null") {
		return
	}

	vc.recordKey(directoryKey)
	body := entry
	if !isDirectoryMarkerEntry(entry) {
		body = bareDirectoryView(entry)
	}
	size := int64(filer.FileSize(body))
	if size == 0 {
		size = int64(len(body.Content))
	}
	versionEntry := &VersionEntry{
		Key:          directoryKey,
		VersionId:    "null",
		IsLatest:     true,
		LastModified: time.Unix(entry.Attributes.Mtime, 0),
		ETag:         vc.s3a.getObjectETag(body),
		Size:         size,
		Owner:        vc.s3a.getObjectOwnerFromEntry(entry),
		StorageClass: StorageClass(vc.s3a.getStorageClassFromExtended(entry.Extended)),
	}
	*vc.allVersions = append(*vc.allVersions, versionEntry)
	if vc.directoryMarkers == nil {
		vc.directoryMarkers = map[string]listedDirectoryMarker{}
	}
	vc.directoryMarkers[directoryKey] = listedDirectoryMarker{directory: entry, version: versionEntry}
}

// listedPage is one page of a folder's listing.
type listedPage struct {
	entries []*filer_pb.Entry
	whole   bool // the folder has no other entries
	isLast  bool
	byName  bool // the store lists in name order
}

// newListedPage looks at the entries for the order of the store: Elasticsearch
// lists by a hash. A few names can be in order by chance, so a short page is
// not taken for proof.
func newListedPage(entries []*filer_pb.Entry, fromStart, isLast bool) listedPage {
	return listedPage{
		entries: entries,
		whole:   fromStart && isLast,
		isLast:  isLast,
		byName:  len(entries) >= 16 && slices.IsSortedFunc(entries, func(a, b *filer_pb.Entry) int { return strings.Compare(a.Name, b.Name) }),
	}
}

// find returns the entry with the name, nil if the page has none. known is
// false when the entry can still be on another page.
func (p listedPage) find(name string) (entry *filer_pb.Entry, known bool) {
	if !p.byName {
		if i := slices.IndexFunc(p.entries, func(e *filer_pb.Entry) bool { return e.Name == name }); i >= 0 {
			return p.entries[i], true
		}
		return nil, p.whole
	}
	i, found := slices.BinarySearchFunc(p.entries, name, func(e *filer_pb.Entry, name string) int {
		return strings.Compare(e.Name, name)
	})
	if found {
		return p.entries[i], true
	}
	return nil, p.isLast || i < len(p.entries) &&
		(sortsBeforeInAnyOrder(name, p.entries[i].Name) || sortsBeforeInAnyOrder(name, p.entries[len(p.entries)-1].Name))
}

// sortsBeforeInAnyOrder reports whether a sorts before b both by bytes and by
// ArangoDB's ICU order, which puts `_` before `.` and folds case and accents.
// The two agree only where a and b first differ at ASCII letters or digits.
func sortsBeforeInAnyOrder(a, b string) bool {
	k := 0
	for k < len(a) && k < len(b) && a[k] == b[k] {
		k++
	}
	if k == len(a) || k == len(b) || !isASCIIAlnum(a[k]) || !isASCIIAlnum(b[k]) {
		return false
	}
	return a[k] < b[k] && unicode.ToLower(rune(a[k])) < unicode.ToLower(rune(b[k]))
}

func isASCIIAlnum(c byte) bool {
	return '0' <= c && c <= '9' || 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z'
}

// processRegularFile handles a regular file entry (pre-versioning or suspended-versioning object)
func (vc *versionCollector) processRegularFile(currentPath, entryPath string, entry *filer_pb.Entry, page listedPage) error {
	objectKey := entryPath
	normalizedObjectKey := s3_constants.NormalizeObjectKey(objectKey)

	// Skip files before keyMarker
	if vc.shouldSkipObjectForMarker(normalizedObjectKey) {
		return nil
	}

	// For keyMarker match, skip if this null version was already returned
	if vc.shouldSkipVersionForMarker(normalizedObjectKey, "null") {
		return nil
	}

	// Skip if already processed via .versions directory
	if vc.processedObjects[objectKey] || vc.processedObjects[normalizedObjectKey] {
		return nil
	}

	// Check if this file has version metadata
	hasVersionMeta := entry.Extended != nil && entry.Extended[s3_constants.ExtVersionIdKey] != nil

	// Check if a .versions directory exists for this object
	versionsEntryName := entry.Name + s3_constants.VersionsFolder
	versionsDirEntry, known := page.find(versionsEntryName)
	if !known {
		var err error
		if versionsDirEntry, err = vc.getEntry(currentPath, versionsEntryName); err != nil && !isFilerNotFound(err) {
			return err
		}
	}
	if versionsDirEntry != nil && !isHistoryFolder(versionsDirEntry, vc.unversioned) {
		versionsDirEntry = nil
	}
	if versionsDirEntry != nil && !hasVersionMeta {
		// .versions exists but file has no version metadata - check for null version in .versions
		versions, err := vc.getObjectVersionList(normalizedObjectKey, versionsDirEntry)
		if err != nil && !isFilerNotFound(err) {
			return err
		}
		for _, v := range versions {
			if v.VersionId == "null" {
				// Null version exists in .versions, skip this file
				vc.processedObjects[objectKey] = true
				vc.processedObjects[normalizedObjectKey] = true
				return nil
			}
		}
	}

	// Check for duplicate
	versionKey := normalizedObjectKey + ":null"
	if vc.seenVersionIds[versionKey] {
		return nil
	}
	vc.seenVersionIds[versionKey] = true

	// A latest-version pointer on the .versions sibling names the current version
	// and outranks a stale null-current signal a recompute may not have cleared
	// yet. With no pointer, the explicit signal decides; with neither, the
	// sibling may still hold replicated versions the lagging pointer has not
	// caught up with, and the nullObjectWins rule decides.
	isLatest := true
	if versionsDirEntry != nil {
		pointed := vc.s3a.latestPointerVersionId(versionsDirEntry) != ""
		if pointed {
			another, err := pointsToAnotherKey(vc.getEntry, currentPath+"/"+versionsEntryName, versionsDirEntry)
			if err != nil {
				return err
			}
			pointed = !another
		}
		if pointed {
			isLatest = false
		} else if !nullVersionIsLatest(versionsDirEntry) {
			latestVersion, _, _, _, scanErr := scanLatestVersionEntry(vc.list, currentPath+"/"+versionsEntryName)
			if scanErr != nil && !isFilerNotFound(scanErr) {
				return scanErr
			}
			if latestVersion != nil && !nullObjectWins(entry, latestVersion) {
				isLatest = false
			}
		}
	}

	vc.recordKey(normalizedObjectKey)
	versionEntry := &VersionEntry{
		Key:          normalizedObjectKey,
		VersionId:    "null",
		IsLatest:     isLatest,
		LastModified: time.Unix(entry.Attributes.Mtime, 0),
		ETag:         vc.s3a.getObjectETag(entry),
		Size:         int64(filer.FileSize(entry)),
		Owner:        vc.s3a.getObjectOwnerFromEntry(entry),
		StorageClass: StorageClass(vc.s3a.getStorageClassFromExtended(entry.Extended)),
	}
	*vc.allVersions = append(*vc.allVersions, versionEntry)
	return nil
}

// findVersionsRecursively searches for .versions directories and regular files recursively
// with efficient pagination support. It skips objects before keyMarker and applies versionIdMarker filtering.
// maxCollect limits the number of versions to collect for memory efficiency (must be > 0)
// delimiter and commonPrefixes are used to group keys that share a common prefix
func (s3a *S3ApiServer) findVersionsRecursively(currentPath, relativePath string, allVersions *[]interface{}, processedObjects map[string]bool, seenVersionIds map[string]bool, bucket, prefix, keyMarker, versionIdMarker, delimiter string, commonPrefixes map[string]bool, maxCollect int) error {
	vc := &versionCollector{
		s3a:              s3a,
		list:             s3a.list,
		getEntry:         s3a.getEntry,
		bucket:           bucket,
		prefix:           prefix,
		keyMarker:        keyMarker,
		versionIdMarker:  versionIdMarker,
		maxCollect:       maxCollect,
		allVersions:      allVersions,
		processedObjects: processedObjects,
		seenVersionIds:   seenVersionIds,
		delimiter:        delimiter,
		commonPrefixes:   commonPrefixes,
	}
	versioned, versioningErr := s3a.isVersioningConfigured(bucket)
	vc.unversioned = versioningErr == nil && !versioned

	walked := false
	var walkErr error
	vc.prefetchFiler = s3a.getFilerAddress()
	// The walk's own listings fail over by themselves. The read-ahead stays with one
	// filer, and must neither run the walk again on another nor count for the filer
	// when the walk had to leave it.
	clientErr := s3a.withFiler(vc.prefetchFiler, false, func(client filer_pb.SeaweedFilerClient) error {
		vc.prefetch = newListPrefetcher(context.Background(), client, uint16(maxCollect-1), vc.descends)
		defer vc.prefetch.close()
		walked = true
		walkErr = vc.collectVersions(currentPath, relativePath)
		return nil
	})
	if clientErr != nil && !walked {
		return vc.collectVersions(currentPath, relativePath)
	}
	return walkErr
}

// collectVersions recursively collects versions from the given path
func (vc *versionCollector) collectVersions(currentPath, relativePath string) error {
	startFrom := ""
	inclusive := false
	// On the first iteration, skip ahead to the marker position to avoid
	// re-scanning all entries before the marker on every paginated request.
	if markerStart, ok := vc.computeStartFrom(relativePath); ok && markerStart != "" {
		startFrom = markerStart
		inclusive = true
	}
	listPrefix := vc.computeListPrefix(relativePath)
	for {
		if bound, bounded := vc.collectBound(relativePath); vc.isFull() && bounded && startFrom >= bound {
			return nil
		}

		fromStart := startFrom == ""
		entries, isLast, err := vc.listFolder(currentPath, listPrefix, startFrom, inclusive, filer.PaginationSize)
		// After the first batch, use exclusive mode for standard pagination
		inclusive = false
		if err != nil {
			return err
		}
		page := newListedPage(entries, fromStart, isLast)
		for _, entry := range entries {
			// The walk lists only a part of the folders that lead to the prefix or
			// to the marker, and passes over those before the marker. A .versions
			// folder stands for its key.
			if !vc.descends(entry) {
				continue
			}
			folder := path.Join(relativePath, entry.Name)
			key := folder + "/"
			if isHistoryFolder(entry, vc.unversioned) {
				key = versionsFolderKey(folder)
			}
			if strings.HasPrefix(key, vc.prefix) && key >= vc.keyMarker {
				vc.readAhead().add(currentPath + "/" + entry.Name)
			}
		}

		for _, entry := range entries {
			if !vc.mayCollect(relativePath, entry.Name) {
				return nil
			}
			startFrom = entry.Name
			entryPath := path.Join(relativePath, entry.Name)

			if !vc.matchesPrefixFilter(entryPath, entry.IsDirectory) {
				continue
			}

			// Skip .uploads directory
			if entry.IsDirectory && strings.HasPrefix(entry.Name, s3_constants.MultipartUploadsFolder) {
				continue
			}

			// A .versions directory stands for the key it holds the versions of: the
			// prefix and the delimiter apply to that key, not to the directory's name.
			fullKey := entryPath
			isVersionsDirectory := isHistoryFolder(entry, vc.unversioned)
			if isVersionsDirectory {
				fullKey = strings.TrimSuffix(entryPath, s3_constants.VersionsFolder)
				if !strings.HasPrefix(fullKey, vc.prefix) {
					continue
				}
			} else if entry.IsDirectory {
				fullKey += "/"
			}

			// Group into common prefixes if delimiter is found after the prefix
			if vc.delimiter != "" {
				if strings.HasPrefix(fullKey, vc.prefix) {
					remainder := fullKey[len(vc.prefix):]
					if idx := strings.Index(remainder, vc.delimiter); idx >= 0 {
						commonPrefix := vc.prefix + remainder[:idx+len(vc.delimiter)]

						// Add to CommonPrefixes set if it hasn't been returned yet
						if !vc.commonPrefixes[commonPrefix] {
							// Filter by keyMarker to ensure proper pagination behavior
							if vc.keyMarker != "" && commonPrefix <= vc.keyMarker {
								continue
							}
							vc.commonPrefixes[commonPrefix] = true
							vc.recordKey(commonPrefix)
						}

						// The prefix rolled up here belongs to the keys nested under this
						// entry. A prefix object is also a key of its own, and that key
						// carries no trailing slash, so it does not roll up with them.
						if entry.IsPrefixObject() {
							if err := vc.processPrefixObject(currentPath, entryPath, entry, page); err != nil {
								return err
							}
						}

						// Skip further processing (recursion or addition) for this entry
						// because it has been rolled up into the CommonPrefix
						continue
					}
				}
			}

			if isVersionsDirectory {
				if err := vc.processVersionsDirectory(entryPath, entry); err != nil {
					return err
				}
			} else if entry.IsDirectory {
				if err := vc.processDirectory(currentPath, entryPath, entry, page); err != nil {
					return err
				}
			} else if err := vc.processRegularFile(currentPath, entryPath, entry, page); err != nil {
				return err
			}
		}

		if isLast {
			break
		}
	}
	return nil
}

// processPrefixObject emits the null version of a key that other keys are nested
// under. The key carries no trailing slash, so it is a null object like any other and
// needs the same reconciliation against a .versions sibling - but the directory it is
// stored on is walked as an ancestor of the requested prefix, which its own key does
// not have to match.
func (vc *versionCollector) processPrefixObject(currentPath, entryPath string, entry *filer_pb.Entry, page listedPage) error {
	if !strings.HasPrefix(entryPath, vc.prefix) {
		return nil
	}
	if vc.delimiter != "" && strings.Contains(entryPath[len(vc.prefix):], vc.delimiter) {
		// The key folds into the same CommonPrefix its nested keys do.
		return nil
	}
	return vc.processRegularFile(currentPath, entryPath, entry, page)
}

// processDirectory handles directory entries
func (vc *versionCollector) processDirectory(currentPath, entryPath string, entry *filer_pb.Entry, page listedPage) error {
	// Handle explicit S3 directory object. Match ListObjectsV2's
	// IsDirectoryKeyObject (any non-empty mime), not just FolderMimeType:
	// an SDK PutObject of "dir/" carries a default Content-Type, so the two
	// listings must agree on what counts as a directory key.
	if entry.IsPrefixObject() {
		if err := vc.processPrefixObject(currentPath, entryPath, entry, page); err != nil {
			return err
		}
	} else if entry.IsDirectoryKeyObject() {
		vc.processExplicitDirectory(entryPath, entry)
	}

	// Skip entire subdirectory if all keys within it are before the keyMarker.
	// All object keys under this directory start with entryPath+"/". If the marker
	// doesn't descend into this directory and entryPath+"/" sorts before the marker,
	// then every key in this subtree was already returned in a previous page.
	if vc.keyMarker != "" && !strings.HasPrefix(vc.keyMarker, entryPath+"/") && entryPath+"/" < vc.keyMarker {
		return nil
	}

	// Once the page is full, a subtree whose keys all sort above maxKey cannot
	// contribute to it.
	if bound, bounded := vc.collectBound(entryPath); vc.isFull() && bounded && bound == "" {
		return nil
	}

	// Recursively search subdirectory
	fullPath := path.Join(currentPath, entry.Name)
	if err := vc.collectVersions(fullPath, entryPath); err != nil && !isFilerNotFound(err) {
		return err
	}

	return nil
}

// latestPointerVersionId returns the version that the latest pointer of a .versions
// folder names, or "" when it names none: only a delete marker is a "null" version
// there, so another "null" one is the object of another key.
func (s3a *S3ApiServer) latestPointerVersionId(versionsEntry *filer_pb.Entry) string {
	extended := versionsEntry.GetExtended()
	versionId := string(extended[s3_constants.ExtLatestVersionIdKey])
	_, named := extended[s3_constants.ExtLatestVersionFileNameKey]
	if versionId == "null" && string(extended[s3_constants.ExtLatestVersionIsDeleteMarker]) != "true" ||
		named && s3_constants.LatestVersionFileName(extended) != s3a.getVersionFileName(versionId) {
		return ""
	}
	return versionId
}

// pointsToAnotherKey reports whether the file in versionsDir that a latest pointer names
// is there but holds no version: it is the object of another key.
func pointsToAnotherKey(getEntry func(dir, name string) (*filer_pb.Entry, error), versionsDir string, versionsEntry *filer_pb.Entry) (bool, error) {
	name := s3_constants.LatestVersionFileName(versionsEntry.GetExtended())
	if name == "" {
		return false, nil
	}
	file, err := getEntry(versionsDir, name)
	if err != nil {
		if isObjectEntryMiss(err) {
			err = nil
		}
		return false, err
	}
	return versionIdFromEntry(file) == "", nil
}

// getObjectVersionList returns all versions of a specific object.
// versionsEntry is the object's .versions directory entry, which every caller
// already holds from listing the parent directory - re-fetching it here would
// cost one extra filer round-trip per object listed.
// Uses pagination to handle objects with more than 1000 versions
func (vc *versionCollector) getObjectVersionList(object string, versionsEntry *filer_pb.Entry) ([]*ObjectVersion, error) {
	var versions []*ObjectVersion

	// A nil entry means the .versions directory is absent: no versions, the
	// same empty result the internal lookup used to produce.
	if versionsEntry == nil {
		return versions, nil
	}

	// All versions are now stored in the .versions directory only
	bucketDir := vc.s3a.bucketDir(vc.bucket)
	versionsObjectPath := object + s3_constants.VersionsFolder
	glog.V(2).Infof("getObjectVersionList: looking for versions of %s/%s in %s", vc.bucket, object, versionsObjectPath)

	latestVersionId := vc.s3a.latestPointerVersionId(versionsEntry)
	pointedFile := string(versionsEntry.GetExtended()[s3_constants.ExtLatestVersionFileNameKey])
	var scan latestVersionScan

	// Use a map to detect and prevent duplicate version IDs
	seenVersionIds := make(map[string]bool)
	versionsDir := bucketDir + "/" + versionsObjectPath

	// Paginate through all version files in the .versions directory
	startFrom := ""
	const pageSize = 1000
	totalEntries := 0

	for {
		entries, isLast, err := vc.listFolder(versionsDir, "", startFrom, false, pageSize)
		if err != nil {
			glog.Warningf("getObjectVersionList: failed to list version files in %s: %v", versionsDir, err)
			return nil, err
		}

		totalEntries += len(entries)

		scan.add(entries...)
		for _, entry := range entries {
			// Track last entry for pagination
			startFrom = entry.Name

			versionId := versionIdFromEntry(entry)
			if versionId == "" {
				if entry.Name == pointedFile {
					latestVersionId = ""
				}
				continue // the object of a key below this folder
			}

			// Check for duplicate version IDs and skip if already seen
			if seenVersionIds[versionId] {
				glog.Warningf("getObjectVersionList: duplicate version ID %s detected for object %s/%s, skipping", versionId, vc.bucket, object)
				continue
			}
			seenVersionIds[versionId] = true

			// Check if this version is the latest by comparing with directory metadata
			isLatest := (versionId == latestVersionId)

			isDeleteMarkerBytes, _ := entry.Extended[s3_constants.ExtDeleteMarkerKey]
			isDeleteMarker := string(isDeleteMarkerBytes) == "true"

			glog.V(2).Infof("getObjectVersionList: found version %s, isLatest=%v, isDeleteMarker=%v", versionId, isLatest, isDeleteMarker)

			// Extract owner ID from entry metadata to avoid retaining full Entry with Chunks
			var ownerID string
			if ownerBytes, exists := entry.Extended[s3_constants.ExtAmzOwnerKey]; exists {
				ownerID = string(ownerBytes)
			}

			version := &ObjectVersion{
				VersionId:      versionId,
				IsLatest:       isLatest,
				IsDeleteMarker: isDeleteMarker,
				LastModified:   time.Unix(entry.Attributes.Mtime, 0),
				OwnerID:        ownerID,
				StorageClass:   vc.s3a.getStorageClassFromExtended(entry.Extended),
			}

			if !isDeleteMarker {
				version.ETag = vc.s3a.getObjectETag(entry)
				version.Size = int64(filer.FileSize(entry))
			}

			versions = append(versions, version)
		}

		// Stop if we've reached the last page
		if isLast || len(entries) == 0 {
			break
		}
	}

	pointed := seenVersionIds[latestVersionId]
	// Clear map to help GC
	clear(seenVersionIds)

	if latest, scannedId, _, _ := scan.latest(); !pointed && latest != nil && (latestVersionId != "" || !nullVersionIsLatest(versionsEntry)) {
		// No pointer to go by: the newest version is the latest, or a newer null
		// object, which processRegularFile lists as such only without a pointer.
		var regular *filer_pb.Entry
		if latestVersionId == "" {
			var err error
			regular, err = vc.getEntry(path.Split(bucketDir + "/" + strings.TrimSuffix(object, "/")))
			if err != nil && !isFilerNotFound(err) {
				return nil, err
			}
		}
		if !isNullVersionObject(regular, object) || !nullObjectWins(regular, latest) {
			for _, version := range versions {
				version.IsLatest = version.VersionId == scannedId
			}
		}
	}

	// Don't sort here - let the main listObjectVersions function handle sorting consistently

	glog.V(2).Infof("getObjectVersionList: returning %d total versions for %s/%s (after deduplication from %d entries)", len(versions), vc.bucket, object, totalEntries)
	for i, version := range versions {
		glog.V(2).Infof("getObjectVersionList: version %d: %s (isLatest=%v, isDeleteMarker=%v)", i, version.VersionId, version.IsLatest, version.IsDeleteMarker)
	}

	return versions, nil
}

// getSpecificObjectVersion retrieves a specific version of an object
func (s3a *S3ApiServer) getSpecificObjectVersion(bucket, object, versionId string) (*filer_pb.Entry, error) {
	if !isValidVersionID(versionId) {
		return nil, errInvalidVersionID
	}
	// Normalize object path to ensure consistency with toFilerPath behavior
	normalizedObject := s3_constants.NormalizeObjectKey(object)

	if versionId == "" {
		// Get current version
		return s3a.getObjectEntryRoutedByKey(bucket, normalizedObject)
	}

	if versionId == "null" {
		// "null" version ID refers to pre-versioning objects stored as regular files
		entry, err := s3a.getObjectEntryRoutedByKey(bucket, normalizedObject)
		if err != nil {
			return nil, fmt.Errorf("null version object %s not found: %w", normalizedObject, err)
		}
		if !isNullVersionObject(entry, normalizedObject) {
			return nil, fmt.Errorf("null version object %s not found: %w", normalizedObject, filer_pb.ErrNotFound)
		}
		return entry, nil
	}

	// Get specific version from .versions directory; it commits on the object's
	// write owner, so read it there ahead of replication.
	versionsDir := s3a.getVersionedObjectDir(bucket, normalizedObject)
	versionFile := s3a.getVersionFileName(versionId)

	entry, err := s3a.getObjectScopedEntryRoutedByKey(bucket, normalizedObject, versionsDir, versionFile)
	if err != nil {
		return nil, fmt.Errorf("version %s not found: %w", versionId, err)
	}

	return entry, nil
}

// deleteSpecificObjectVersion deletes a specific version of an object.
// metadataOnly=true skips per-chunk DeleteFile RPCs at the filer; only
// pass true when the live entry's Attributes.TtlSec > 0 so the volume
// reclaims chunks on its own.
func (s3a *S3ApiServer) deleteSpecificObjectVersion(ctx context.Context, bucket, object, versionId string, metadataOnly bool) error {
	if !isValidVersionID(versionId) {
		return errInvalidVersionID
	}
	// Normalize object path to ensure consistency with toFilerPath behavior
	normalizedObject := s3_constants.NormalizeObjectKey(object)

	if versionId == "" {
		return fmt.Errorf("version ID is required for version-specific deletion")
	}

	// lookup retries transient filer errors and returns filer_pb.ErrNotFound
	// unwrapped, so only a confirmed miss counts as the entry being gone.
	lookup := func(dir, name string) (entry *filer_pb.Entry, err error) {
		err = retryFilerOp(ctx, "deleteSpecificObjectVersion.getEntry "+dir+"/"+name, func() error {
			var getErr error
			entry, getErr = s3a.getEntry(dir, name)
			return getErr
		})
		return entry, err
	}

	if versionId == "null" {
		// Delete "null" version (pre-versioning object stored as regular file)
		bucketDir := s3a.bucketDir(bucket)

		// Check if the object exists
		entry, err := lookup(bucketDir, normalizedObject)
		if err != nil {
			if !errors.Is(err, filer_pb.ErrNotFound) {
				return fmt.Errorf("look up null version %s: %w", normalizedObject, err)
			}
			// Object doesn't exist - this is OK for delete operations (idempotent)
			glog.V(2).Infof("deleteSpecificObjectVersion: null version object %s already deleted or doesn't exist", normalizedObject)
			return nil
		}
		// getSpecificObjectVersion finds no null version here, so no lock was checked.
		if !isNullVersionObject(entry, normalizedObject) {
			return nil
		}

		// Delete the regular file. rmObject takes a parent and a name, and the demote
		// it falls back to for an entry other keys are nested under writes the entry
		// back under that parent - so a key with a slash in it has to be split first.
		dir, name := util.NewFullPath(bucketDir, normalizedObject).DirAndName()
		deleteErr := s3a.rmObject(ctx, dir, name, !metadataOnly, false)
		if deleteErr != nil {
			// Check if file was already deleted by another process. Read once:
			// if the recheck fails too, the error lets the caller retry the delete.
			_, checkErr := s3a.getEntry(bucketDir, normalizedObject)
			if errors.Is(checkErr, filer_pb.ErrNotFound) {
				// File doesn't exist anymore, deletion was successful
				return nil
			}
			if checkErr != nil {
				return fmt.Errorf("failed to delete null version %s: %v (recheck failed: %v)", normalizedObject, deleteErr, checkErr)
			}
			return fmt.Errorf("failed to delete null version %s: %w", normalizedObject, deleteErr)
		}
		return nil
	}

	return s3a.deleteVersionFile(ctx, bucket, normalizedObject, versionId, metadataOnly)
}

// deleteVersionFile deletes the version stored under .versions, repointing the
// latest pointer first when it names that version. A suspended delete's "null"
// marker is such a file, unlike the null object deleteSpecificObjectVersion
// removes for "null".
func (s3a *S3ApiServer) deleteVersionFile(ctx context.Context, bucket, normalizedObject, versionId string, metadataOnly bool) error {
	versionsDir := s3a.getVersionedObjectDir(bucket, normalizedObject)
	versionFile := s3a.getVersionFileName(versionId)

	// Check if this is the latest version before attempting deletion (for potential metadata update)
	var versionsEntry *filer_pb.Entry
	dirErr := retryFilerOp(ctx, "deleteVersionFile.getEntry "+versionsDir, func() error {
		var getErr error
		versionsEntry, getErr = s3a.getEntry(s3a.bucketDir(bucket), normalizedObject+s3_constants.VersionsFolder)
		return getErr
	})
	if dirErr != nil && !errors.Is(dirErr, filer_pb.ErrNotFound) {
		// Without the pointer we cannot tell whether this is the latest
		// version, and deleting the latest without repointing it first
		// leaves the pointer dangling.
		return fmt.Errorf("look up versions directory of %s: %w", normalizedObject, dirErr)
	}
	isLatestVersion := false
	if dirErr == nil && versionsEntry.Extended != nil {
		if latestVersionIdBytes, hasLatest := versionsEntry.Extended[s3_constants.ExtLatestVersionIdKey]; hasLatest {
			isLatestVersion = (string(latestVersionIdBytes) == versionId)
		}
	}

	// Option 1: when deleting the current latest, repoint the .versions/
	// pointer BEFORE removing the blob. A failure between the two steps
	// then leaves a recoverable orphan blob (the pointer is already
	// consistent, GETs serve the prior version or NoSuchKey correctly)
	// instead of a dangling pointer (which forces every subsequent GET
	// through the 10-retry self-heal path and returns NoSuchKey for
	// objects whose latest version was singleton).
	var (
		prePointerRolled bool
		preWasSingleton  bool
	)
	if isLatestVersion {
		rolled, singleton, prepErr := s3a.repointLatestBeforeDeletion(ctx, bucket, normalizedObject, versionId)
		if prepErr != nil {
			// Surface to the client so they can retry the DELETE. The
			// blob has NOT been removed yet, so retrying is safe.
			return fmt.Errorf("failed to repoint latest version before deleting %s: %w", versionId, prepErr)
		}
		prePointerRolled = rolled
		preWasSingleton = singleton
	}

	// Attempt to delete the version file
	// Note: We don't check if the file exists first to avoid race conditions
	// The deletion operation should be idempotent
	deleteErr := s3a.rm(ctx, versionsDir, versionFile, !metadataOnly, false)
	if deleteErr != nil {
		// Check if file was already deleted by another process (race condition handling).
		// Read once: if the recheck fails too, the error lets the caller retry the delete.
		_, checkErr := s3a.getEntry(versionsDir, versionFile)
		if errors.Is(checkErr, filer_pb.ErrNotFound) {
			// File doesn't exist anymore, deletion was successful (another thread deleted it)
			glog.V(2).Infof("deleteVersionFile: version %s for %s/%s already deleted by another process", versionId, bucket, normalizedObject)
			return nil
		}
		if checkErr != nil {
			return fmt.Errorf("failed to delete version %s: %v (recheck failed: %v)", versionId, deleteErr, checkErr)
		}
		// File still exists but deletion failed for another reason
		return fmt.Errorf("failed to delete version %s: %w", versionId, deleteErr)
	}

	switch {
	case isLatestVersion && prePointerRolled && preWasSingleton:
		// Pre-roll cleared a singleton pointer. The blob is now gone,
		// so the .versions/ directory should be empty — try to tear it
		// down. Non-recursive: any orphan from older code paths leaves
		// the directory in place for the empty-folder cleaner or our
		// reconciler to handle.
		if rmErr := s3a.rmVersionsDir(ctx, bucket, normalizedObject); rmErr != nil {
			glog.V(2).Infof("deleteVersionFile: deferring .versions/ teardown for %s/%s: %v", bucket, normalizedObject, rmErr)
		}
	case isLatestVersion && !prePointerRolled:
		// Multi-version case where another version still exists, or the
		// pre-step decided the pointer was no longer ours to roll. Run
		// the post-deletion reconciliation: it updates the pointer to
		// the new latest and tears down .versions/ when nothing remains.
		if err := s3a.updateLatestVersionAfterDeletion(ctx, bucket, normalizedObject); err != nil {
			// Option 2: surface this so the operator sees the load-bearing
			// failure, and queue the path for the reconciler to retry off
			// the hot path. The blob delete already succeeded, so we don't
			// want to fail the client request (Veeam et al. treat 5xx on
			// DELETE as a hard storage error) — but we MUST drive the
			// pointer to consistency, otherwise the next read pays the
			// self-heal cost.
			versioningHealErrorf("produced", "bucket=%s key=%s reason=update_after_delete_failed err=%v queued_for_reconciler=true", bucket, normalizedObject, err)
			if s3a.versionsHealQueue != nil {
				s3a.versionsHealQueue.Enqueue(bucket, normalizedObject)
			}
		}
	}

	return nil
}

// repointAfterNullVersionDelete makes the newest version latest once the null
// object is gone. It is a request of its own, so the delete stands whatever
// becomes of it, and a failure is left to the reconciler.
func (s3a *S3ApiServer) repointAfterNullVersionDelete(bucket, object string) {
	object = s3_constants.NormalizeObjectKey(object)
	err := s3a.repointEmptyLatestPointer(bucket, object)
	if err == nil {
		return
	}
	versioningHealErrorf("produced", "bucket=%s key=%s reason=update_after_delete_failed err=%v queued_for_reconciler=true", bucket, object, err)
	if s3a.versionsHealQueue != nil {
		s3a.versionsHealQueue.Enqueue(bucket, object)
	}
}

// repointEmptyLatestPointer makes the newest version latest where a key has
// history, an empty pointer and no null object. The write owner repoints under
// the key's lock, and only while the key and the .versions directory are still
// as seen, so what was written meanwhile stays current.
func (s3a *S3ApiServer) repointEmptyLatestPointer(bucket, object string) error {
	for range 3 {
		if changed, err := s3a.tryRepointEmptyLatestPointer(bucket, object); !changed {
			return err
		}
	}
	return fmt.Errorf("%s/%s keeps changing", bucket, object)
}

// tryRepointEmptyLatestPointer reports whether the key changed after it was
// looked at, so that nothing was done.
func (s3a *S3ApiServer) tryRepointEmptyLatestPointer(bucket, object string) (changed bool, err error) {
	useInvertedFormat, versionsEntry, err := s3a.lookupVersionIdFormat(bucket, object)
	if err != nil || versionsEntry == nil || s3_constants.LatestVersionFileName(versionsEntry.Extended) != "" {
		return false, err
	}
	// Nothing may be stored at the key. A directory there, with other keys below,
	// is no object.
	condition := []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_NOT_EXISTS}}
	if entry, err := s3a.getObjectEntryRoutedByKey(bucket, object); err == nil {
		if isNullVersionObject(entry, object) {
			return false, nil
		}
		condition = []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: entry}}
	} else if !isFilerNotFound(err) {
		return false, err
	}
	recompute := s3a.latestPointerRecompute(bucket, object, useInvertedFormat, "", true)
	recompute.ConditionKey = s3a.toFilerPath(bucket, object+s3_constants.VersionsFolder)
	recompute.Condition = &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
		{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: versionsEntry},
	}}
	resp, err := s3a.objectTxnOnFiler(context.Background(), s3a.objectWriteOwner(bucket, object), &filer_pb.ObjectTransactionRequest{
		LockKey:   s3a.toFilerPath(bucket, object),
		RouteKey:  s3a.objectRouteKey(bucket, object),
		Condition: &filer_pb.WriteCondition{Clauses: condition},
		Mutations: []*filer_pb.ObjectMutation{recompute},
	})
	if err != nil {
		return false, err
	}
	if resp.ErrorCode == filer_pb.FilerError_PRECONDITION_FAILED {
		return true, nil
	}
	if resp.Error != "" {
		return false, errors.New(resp.Error)
	}
	return false, nil
}

// nullVersionIsNext reports whether the key has a null version, the object stored
// at its own path, that was written after newest, the newest of the versions that
// stay when the latest one goes, or nil. It is the next one then.
func (s3a *S3ApiServer) nullVersionIsNext(ctx context.Context, bucket, normalizedObject string, newest *filer_pb.Entry) (bool, error) {
	var null *filer_pb.Entry
	if err := retryFilerOp(ctx, "nullVersionIsNext.getEntry", func() (getErr error) {
		null, getErr = s3a.getObjectEntryRoutedByKey(bucket, normalizedObject)
		return getErr
	}); err != nil {
		if isFilerNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("look up null version of %s: %w", normalizedObject, err)
	}
	return isNullVersionObject(null, normalizedObject) && nullObjectWins(null, newest), nil
}

// makeNullVersionLatest has the attributes of a .versions entry name no version as
// the latest, but the null version.
func makeNullVersionLatest(extended map[string][]byte) {
	delete(extended, s3_constants.ExtLatestVersionIdKey)
	delete(extended, s3_constants.ExtLatestVersionFileNameKey)
	clearCachedVersionMetadata(extended)
	extended[s3_constants.ExtNullVersionIsLatestKey] = []byte("true")
}

// repointLatestBeforeDeletion is the "option 1" pre-step for deleting a
// version that the .versions/ pointer currently names. It scans the
// directory to find the next-newest version excluding the one about to
// be deleted, and either repoints to it (multi-version case) or clears
// the pointer entirely (single-version case). When this returns rolled
// = true the caller should NOT run updateLatestVersionAfterDeletion
// after the blob rm — the pointer is already consistent.
//
// wasSingleton = true indicates the caller cleared a singleton pointer.
// After the caller's blob rm completes, deleteSpecificObjectVersion is
// expected to run the post-deletion .versions/ teardown so the now-empty
// directory entry is removed; doing that teardown inside this function
// (i.e. before the blob rm) always fails with "non-empty folder" because
// the blob is still present.
//
// When this returns rolled = false the .versions/ pointer was not in
// sync with the caller's view (some concurrent writer changed it) and
// the current deletion is no longer touching the latest, or the filer may
// refuse to delete the version; the caller proceeds with the historical
// multi-step path which will re-snapshot the state inside
// updateLatestVersionAfterDeletion.
//
// All load-bearing filer ops here are wrapped in retryFilerOp so the
// pre-roll matches the resilience of the post-roll path; without this,
// a transient filer hiccup during the pre-step would cause the caller
// to fall back to the legacy non-atomic flow.
func (s3a *S3ApiServer) repointLatestBeforeDeletion(ctx context.Context, bucket, normalizedObject, versionIdToDelete string) (rolled bool, wasSingleton bool, err error) {
	bucketDir := s3a.bucketDir(bucket)
	versionsObjectPath := normalizedObject + s3_constants.VersionsFolder
	versionsDir := bucketDir + "/" + versionsObjectPath

	// Find the chronologically newest *other* version (excluding the
	// one we're about to delete). For singleton objects this returns
	// nil; for multi-version it returns the previous version.
	var (
		newLatestEntry        *filer_pb.Entry
		newLatestVersionId    string
		newLatestVersionFile  string
		newLatestIsDeleteMark bool
		scan                  latestVersionScan
		startFrom             string
	)
	for {
		var (
			entries []*filer_pb.Entry
			isLast  bool
		)
		if listErr := retryFilerOp(ctx, "repointLatestBeforeDeletion.list", func() error {
			var lerr error
			entries, isLast, lerr = s3a.list(versionsDir, "", startFrom, false, filer.PaginationSize)
			return lerr
		}); listErr != nil {
			return false, false, fmt.Errorf("list %s: %w", versionsDir, listErr)
		}
		for _, entry := range entries {
			if entry == nil || entry.Extended == nil {
				continue
			}
			vidBytes, ok := entry.Extended[s3_constants.ExtVersionIdKey]
			if !ok {
				continue
			}
			if string(vidBytes) == versionIdToDelete {
				if mayBeWriteOnce(entry) {
					// The filer can refuse the delete, and this version stays latest then.
					return false, false, nil
				}
				continue
			}
			scan.add(entry)
		}
		if isLast || len(entries) == 0 {
			break
		}
		startFrom = entries[len(entries)-1].Name
	}
	newLatestEntry, newLatestVersionId, newLatestVersionFile, newLatestIsDeleteMark = scan.latest()

	// Re-fetch the .versions/ entry so the CAS persist below sees the
	// most recent Extended state. Distinguish NotFound (directory
	// already gone — vacuous consistency, skip the post-step) from
	// transient errors (must surface so the caller aborts before the
	// blob rm — otherwise we'd remove the blob without having updated
	// the pointer, reproducing the very dangling-state this PR fixes).
	var versionsEntry *filer_pb.Entry
	if getErr := retryFilerOp(ctx, "repointLatestBeforeDeletion.getEntry", func() error {
		var gerr error
		versionsEntry, gerr = s3a.getEntry(bucketDir, versionsObjectPath)
		return gerr
	}); getErr != nil {
		if errors.Is(getErr, filer_pb.ErrNotFound) || status.Code(getErr) == codes.NotFound {
			// Directory already gone. Pointer is vacuously consistent.
			return true, false, nil
		}
		return false, false, fmt.Errorf("read .versions entry: %w", getErr)
	}
	if versionsEntry.Extended == nil {
		return false, false, nil
	}
	currentLatestIdBytes, hasCurrent := versionsEntry.Extended[s3_constants.ExtLatestVersionIdKey]
	if !hasCurrent || string(currentLatestIdBytes) != versionIdToDelete {
		// A concurrent writer already moved the pointer; our delete is
		// no longer the latest. Caller falls back to the existing path.
		return false, false, nil
	}

	nullIsNext, nullErr := s3a.nullVersionIsNext(ctx, bucket, normalizedObject, newLatestEntry)
	if nullErr != nil {
		return false, false, nullErr
	}
	if nullIsNext {
		makeNullVersionLatest(versionsEntry.Extended)
		glog.V(2).Infof("repointLatestBeforeDeletion: %s/%s pre-roll to the null version before deleting %s", bucket, normalizedObject, versionIdToDelete)
	} else if newLatestEntry != nil {
		// Multi-version: repoint to the prior latest.
		versionsEntry.Extended[s3_constants.ExtLatestVersionIdKey] = []byte(newLatestVersionId)
		versionsEntry.Extended[s3_constants.ExtLatestVersionFileNameKey] = []byte(newLatestVersionFile)
		setCachedListMetadata(versionsEntry, newLatestEntry)
		glog.V(2).Infof("repointLatestBeforeDeletion: %s/%s pre-roll to %s (deleteMarker=%v) before deleting %s", bucket, normalizedObject, newLatestVersionId, newLatestIsDeleteMark, versionIdToDelete)
	} else {
		// Singleton: clear the pointer fields. The blob rm and the
		// post-rm .versions/ teardown follow in the caller; if those
		// fail halfway through, the pointer is already absent so
		// reads fall through to a clean NoSuchKey without entering the
		// 10-retry stale-pointer self-heal path.
		delete(versionsEntry.Extended, s3_constants.ExtLatestVersionIdKey)
		delete(versionsEntry.Extended, s3_constants.ExtLatestVersionFileNameKey)
		clearCachedVersionMetadata(versionsEntry.Extended)
		glog.V(2).Infof("repointLatestBeforeDeletion: %s/%s clearing singleton pointer before deleting %s", bucket, normalizedObject, versionIdToDelete)
	}

	if mkErr := retryFilerOp(ctx, "repointLatestBeforeDeletion.mkFile", func() error {
		return s3a.storeVersionsEntry(context.Background(), bucketDir, versionsObjectPath, versionsEntry)
	}); mkErr != nil {
		return false, false, fmt.Errorf("persist repointed pointer: %w", mkErr)
	}
	if newLatestEntry != nil && !nullIsNext {
		s3a.clearVersionNoncurrent(versionsDir, newLatestVersionFile)
	}

	return true, newLatestEntry == nil, nil
}

// retryAttempts and retryStep tune the bounded retries used when the
// load-bearing filer ops in updateLatestVersionAfterDeletion fail with
// transient errors. Doubled per attempt, capped at retryCap, for a
// worst case of ~3.1s of backoff per op before propagating.
const (
	updateLatestRetryAttempts = 6
	updateLatestRetryStep     = 100 * time.Millisecond
	updateLatestRetryCap      = 2 * time.Second
)

func retryFilerBackoff(attempt int) time.Duration {
	backoff := updateLatestRetryStep << (attempt - 1)
	if backoff <= 0 || backoff > updateLatestRetryCap {
		return updateLatestRetryCap
	}
	return backoff
}

// filerRetryRequestBudget is the total backoff one request may spend across
// every retryFilerOp it drives: the worst case of a single op, so a batch
// whose length the client chooses waits about as long as one key would.
var filerRetryRequestBudget = func() (total time.Duration) {
	for attempt := 1; attempt < updateLatestRetryAttempts; attempt++ {
		total += retryFilerBackoff(attempt)
	}
	return total
}()

type filerRetryBudgetKey struct{}

type filerRetryBudget struct {
	mu        sync.Mutex
	remaining time.Duration
	// what the request may pause for keys that other clients keep writing
	busyKeys time.Duration
}

// withFilerRetryBudget hands every retryFilerOp reached through ctx one shared
// allowance, so per-key backoff no longer multiplies by the number of keys.
func withFilerRetryBudget(ctx context.Context, total time.Duration) context.Context {
	return context.WithValue(ctx, filerRetryBudgetKey{}, &filerRetryBudget{remaining: total, busyKeys: busyKeyDeleteTimeout})
}

func filerRetryBudgetFrom(ctx context.Context) *filerRetryBudget {
	budget, _ := ctx.Value(filerRetryBudgetKey{}).(*filerRetryBudget)
	return budget
}

// take reserves up to d of what is left, reporting false once nothing is.
func (b *filerRetryBudget) take(d time.Duration) (time.Duration, bool) {
	return b.takeFrom(&b.remaining, d)
}

func (b *filerRetryBudget) takeFrom(left *time.Duration, d time.Duration) (time.Duration, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if *left <= 0 {
		return 0, false
	}
	if d > *left {
		d = *left
	}
	*left -= d
	return d, true
}

// isRetryableFilerErr reports whether err is worth retrying through
// retryFilerOp. Terminal conditions return false so the caller surfaces
// them immediately without the backoff delay or the retry-budget
// wrapper:
//
//   - NotFound: the entry genuinely doesn't exist. Retrying won't make
//     it appear, and callers (e.g. repointLatestBeforeDeletion) want
//     to act on this directly.
//   - non-empty folder: the filer looked and the children are there, so
//     the answer will not change; callers act on it directly too.
//   - context.Canceled / DeadlineExceeded: the request was aborted by
//     the client or hit a deadline. Continuing to retry just delays
//     the failure return.
//
// Everything else (gRPC Unavailable, transient network errors, filer
// overload signals, etc.) is treated as retryable.
func isRetryableFilerErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, filer_pb.ErrNotFound) || errors.Is(err, filer.ErrNonEmptyFolder) {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if keptByPathRule(err) {
		return false
	}
	// the same conditions once they have crossed gRPC, where a cancelled
	// context arrives as a status and no longer matches the sentinel above
	switch status.Code(err) {
	case codes.NotFound, codes.Canceled, codes.DeadlineExceeded:
		return false
	}
	return true
}

func retryFilerOp(ctx context.Context, name string, fn func() error) error {
	var lastErr error
	budget := filerRetryBudgetFrom(ctx)
	for attempt := 1; attempt <= updateLatestRetryAttempts; attempt++ {
		err := fn()
		if err == nil {
			if attempt > 1 {
				glog.V(1).Infof("retryFilerOp: %s succeeded on attempt %d", name, attempt)
			}
			return nil
		}
		if !isRetryableFilerErr(err) {
			// Terminal — return raw so callers can errors.Is /
			// status.Code on the unwrapped error and avoid the
			// retry-budget delay.
			return err
		}
		lastErr = err
		if attempt == updateLatestRetryAttempts {
			break
		}
		backoff := retryFilerBackoff(attempt)
		if budget != nil {
			granted, ok := budget.take(backoff)
			if !ok {
				return fmt.Errorf("%s stopped after %d attempts, request retry allowance spent: %w", name, attempt, lastErr)
			}
			backoff = granted
		}
		// Context-aware backoff so a server shutdown / client
		// disconnect cancels the pending retries immediately
		// instead of blocking the goroutine.
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return fmt.Errorf("%s exhausted %d retries: %w", name, updateLatestRetryAttempts, lastErr)
}

// updateLatestVersionAfterDeletion finds the new latest version after deleting
// the current latest. The pointer may refer to a delete marker: if a delete
// marker is chronologically newer than the most recent remaining content
// version, S3 semantics treat the object as deleted and the pointer must
// reflect that. Restricting the scan to content versions here would resurrect
// the object by promoting an older content version over a newer delete marker.
//
// All load-bearing filer interactions (list, getEntry, mkFile, rm) are
// retried with bounded backoff. The function now returns a non-nil error
// when those retries are exhausted; the caller is expected to surface the
// failure (log + enqueue for the reconciler) instead of swallowing it,
// which was the historic behaviour that left dangling pointers in place.
func (s3a *S3ApiServer) updateLatestVersionAfterDeletion(ctx context.Context, bucket, object string) error {
	bucketDir := s3a.bucketDir(bucket)
	versionsObjectPath := object + s3_constants.VersionsFolder
	versionsDir := bucketDir + "/" + versionsObjectPath

	glog.V(1).Infof("updateLatestVersionAfterDeletion: updating latest version for %s/%s, listing %s", bucket, object, versionsDir)

	// Paginate through all remaining entries and keep a running best candidate.
	// A single-shot list would miss the true latest for old-format (raw
	// timestamp) version ids when the directory exceeds one page, since filer
	// order is lexicographic-ascending = oldest-first for that format.
	//
	// orphanSamples captures up to orphanSampleCap names that DID appear in
	// the listing but lacked the version-id extended attribute. These are
	// the smoking-gun diagnostic for the "scanned N>0 but no valid latest"
	// anomaly — they're either filer-listing stale entries (just-deleted
	// records still indexed) or residual stubs from interrupted writes.
	const orphanSampleCap = 8
	var (
		latestVersionEntry    *filer_pb.Entry
		latestVersionId       string
		latestVersionFileName string
		latestIsDeleteMarker  bool
		scan                  latestVersionScan
		totalEntries          int
		orphanCount           int
		orphanSamples         []string
		startFrom             string
	)
	for {
		var (
			entries []*filer_pb.Entry
			isLast  bool
		)
		if err := retryFilerOp(ctx, "updateLatestVersionAfterDeletion.list", func() error {
			var listErr error
			entries, isLast, listErr = s3a.list(versionsDir, "", startFrom, false, filer.PaginationSize)
			return listErr
		}); err != nil {
			glog.Errorf("updateLatestVersionAfterDeletion: failed to list versions in %s: %v", versionsDir, err)
			return fmt.Errorf("failed to list versions: %w", err)
		}
		totalEntries += len(entries)
		scan.add(entries...)
		// Count entries with no derivable version id as orphans for diagnostics,
		// using the same detection as selectLatestVersion.
		for _, e := range entries {
			if e == nil {
				continue
			}
			if versionIdFromEntry(e) != "" {
				continue
			}
			orphanCount++
			if len(orphanSamples) < orphanSampleCap {
				orphanSamples = append(orphanSamples, e.Name)
			}
		}
		if isLast || len(entries) == 0 {
			break
		}
		startFrom = entries[len(entries)-1].Name
	}
	latestVersionEntry, latestVersionId, latestVersionFileName, latestIsDeleteMarker = scan.latest()

	if totalEntries > 0 && latestVersionEntry == nil {
		// The scan saw entries but none were valid version blobs. This is
		// the listing-after-rm timing anomaly: a just-deleted record is
		// still indexed in the parent's listing but its extended attrs
		// either weren't loaded or the entry itself is mid-removal. The
		// caller will now fall through to the .versions/ teardown +
		// pointer clear, but operators tracking stranded-state production
		// should see this event.
		samplesSummary := "(none)"
		if len(orphanSamples) > 0 {
			samplesSummary = strings.Join(orphanSamples, ",")
		}
		versioningHealWarningf("anomaly", "bucket=%s key=%s scanned=%d orphan_count=%d orphan_samples=%s reason=listing_has_entries_but_none_have_version_id", bucket, object, totalEntries, orphanCount, samplesSummary)
	} else {
		glog.V(1).Infof("updateLatestVersionAfterDeletion: scanned %d entries in %s", totalEntries, versionsDir)
	}

	// Update the .versions directory metadata
	var versionsEntry *filer_pb.Entry
	if err := retryFilerOp(ctx, "updateLatestVersionAfterDeletion.getEntry", func() error {
		var getErr error
		versionsEntry, getErr = s3a.getEntry(bucketDir, versionsObjectPath)
		return getErr
	}); err != nil {
		return fmt.Errorf("failed to get .versions directory: %w", err)
	}

	if versionsEntry.Extended == nil {
		versionsEntry.Extended = make(map[string][]byte)
	}

	if latestVersionEntry != nil {
		// Update metadata to point at the new latest (content version,
		// delete marker or null version — whichever is chronologically newest).
		nullIsNext, nullErr := s3a.nullVersionIsNext(ctx, bucket, object, latestVersionEntry)
		if nullErr != nil {
			return nullErr
		}
		if nullIsNext {
			makeNullVersionLatest(versionsEntry.Extended)
			glog.V(2).Infof("updateLatestVersionAfterDeletion: the null version of %s/%s is the latest", bucket, object)
		} else {
			versionsEntry.Extended[s3_constants.ExtLatestVersionIdKey] = []byte(latestVersionId)
			versionsEntry.Extended[s3_constants.ExtLatestVersionFileNameKey] = []byte(latestVersionFileName)
			setCachedListMetadata(versionsEntry, latestVersionEntry)
			glog.V(2).Infof("updateLatestVersionAfterDeletion: new latest version for %s/%s is %s (deleteMarker=%v)", bucket, object, latestVersionId, latestIsDeleteMarker)
		}
		if err := retryFilerOp(ctx, "updateLatestVersionAfterDeletion.mkFile", func() error {
			return s3a.storeVersionsEntry(context.Background(), bucketDir, versionsObjectPath, versionsEntry)
		}); err != nil {
			return fmt.Errorf("failed to update .versions directory metadata: %w", err)
		}
		if !nullIsNext {
			s3a.clearVersionNoncurrent(versionsDir, latestVersionFileName)
		}
	} else {
		// No version-tagged entries remain - try to delete the .versions
		// directory. rm is non-recursive, so any stray non-version entries
		// (orphan files from older code paths or interrupted writes that left
		// behind a v_<id> file without the version-id extended attribute)
		// will cause rm to fail.
		//
		// In that case, clear the stale latest-version pointer on the
		// .versions directory entry so subsequent reads return a clean
		// "object absent" instead of repeatedly chasing a missing version
		// file through getLatestObjectVersion's retry loop and the self-heal
		// path on every request. The orphan files remain in the directory
		// (an operator can remove them); from the S3 API perspective, the
		// object is correctly absent.
		glog.V(2).Infof("updateLatestVersionAfterDeletion: no versions left for %s/%s, deleting .versions directory", bucket, object)

		rmErr := s3a.rmVersionsDir(ctx, bucket, object)
		if rmErr == nil {
			return nil
		}
		// "non-empty folder" means orphan entries are blocking the
		// teardown — fall through to the pointer clear. Anything else
		// has already exhausted rm's own retries. Either way we still
		// clear the stale pointer so readers get a clean miss; the
		// directory can be tidied by the reconciler later.
		if errors.Is(rmErr, filer.ErrNonEmptyFolder) || errors.Is(rmErr, errNotVersionsFolder) {
			glog.V(2).Infof("updateLatestVersionAfterDeletion: .versions/ for %s/%s still has orphan entries: %v", bucket, object, rmErr)
			s3a.clearStaleLatestVersionPointer(bucket, object, bucketDir, versionsObjectPath, versionsEntry, "updateLatestVersionAfterDeletion")
			return nil
		}
		if errors.Is(rmErr, errVersionsPathUnsettled) {
			return fmt.Errorf("delete .versions directory: %w", rmErr)
		}
		versioningHealWarningf("teardown_failed", "bucket=%s key=%s err=%v (fell through to clearStale)", bucket, object, rmErr)
		if s3a.clearStaleLatestVersionPointer(bucket, object, bucketDir, versionsObjectPath, versionsEntry, "updateLatestVersionAfterDeletion") {
			// Pointer is consistent again; reader will get NoSuchKey via
			// the clean-miss path. Don't emit `produced` or enqueue the
			// reconciler — there's no stranded state left to heal.
			return nil
		}
		return fmt.Errorf("delete .versions directory: %w", rmErr)
	}

	return nil
}

// clearStaleLatestVersionPointer best-effort clears the latest-version
// pointer on a .versions directory entry when no recoverable version
// remains and the directory cannot be removed (e.g. because of orphan
// entries that lack the version-id extended attribute).
//
// The persist is CAS-style to avoid wiping a pointer that a concurrent
// writer just promoted between the caller's snapshot and this function:
//
//  1. Re-scan .versions for any version-id-tagged entry. If one now
//     exists, abort - either the concurrent writer already updated the
//     pointer or the next read's self-heal will pick up the new entry.
//  2. Re-fetch the live .versions directory entry and require its
//     latest-pointer fields to still match the stale id observed by the
//     caller. If they have changed, abort.
//  3. Persist with mkFile using the live Extended map (with the two
//     pointer fields and cached metadata removed) so any other Extended
//     fields written concurrently between (2) and the persist are
//     preserved.
//
// caller is the source-function name used in log lines so operators can
// trace which path ran the clear.
//
// Returns cleared=true ONLY when this function successfully removed the
// pointer (or the second branch — pointer no longer present — left the
// directory in the intended clean-miss state, which counts as
// already-clear). Concurrent-writer aborts, re-scan errors, and CAS
// mismatches return false so callers that hit a transient teardown
// failure still emit `produced` and enqueue for the reconciler; a
// successful clear lets the caller short-circuit and return nil since
// the pointer is consistent and the next reader gets NoSuchKey via the
// clean-miss path.
func (s3a *S3ApiServer) clearStaleLatestVersionPointer(bucket, object, bucketDir, versionsObjectPath string, versionsEntry *filer_pb.Entry, caller string) (cleared bool) {
	if versionsEntry == nil || versionsEntry.Extended == nil {
		return false
	}
	observedStaleId := string(versionsEntry.Extended[s3_constants.ExtLatestVersionIdKey])
	versionsDir := bucketDir + "/" + versionsObjectPath

	startFrom := ""
	for {
		entries, isLast, listErr := s3a.listObjectScopedEntriesRoutedByKey(bucket, object, versionsDir, "", startFrom, false, filer.PaginationSize)
		if listErr != nil {
			glog.Warningf("%s: re-scan failed for %s/%s, leaving pointer untouched: %v", caller, bucket, object, listErr)
			return false
		}
		if pageEntry, _, _, _ := selectLatestVersion(entries); pageEntry != nil {
			glog.V(1).Infof("%s: skipping pointer clear for %s/%s, concurrent writer added a tagged version", caller, bucket, object)
			return false
		}
		if isLast || len(entries) == 0 {
			break
		}
		startFrom = entries[len(entries)-1].Name
	}

	liveEntry, err := s3a.getObjectScopedEntryRoutedByKey(bucket, object, bucketDir, versionsObjectPath)
	if err != nil {
		// Directory was concurrently removed - reader will get NoSuchKey
		// via the clean-miss path; pointer is effectively cleared.
		return true
	}
	if liveEntry.Extended == nil {
		return true
	}
	currentIdBytes, hasId := liveEntry.Extended[s3_constants.ExtLatestVersionIdKey]
	_, hasFile := liveEntry.Extended[s3_constants.ExtLatestVersionFileNameKey]
	if !hasId && !hasFile {
		// Already cleared by another path.
		return true
	}
	// The live pointer must still be the stale one this clear observed. With an
	// empty observed id, any pointer the re-fetch sees was promoted by a
	// concurrent writer between the rescan and here — a pointer this clear
	// never set out to remove, so leave it alone (the rescan's no-tagged-
	// versions result only covered the pre-promotion directory).
	if string(currentIdBytes) != observedStaleId {
		glog.V(1).Infof("%s: skipping pointer clear for %s/%s, live pointer changed (observed=%s, current=%s)", caller, bucket, object, observedStaleId, string(currentIdBytes))
		return false
	}

	expected := proto.Clone(liveEntry).(*filer_pb.Entry)
	updated := proto.Clone(liveEntry).(*filer_pb.Entry)
	delete(updated.Extended, s3_constants.ExtLatestVersionIdKey)
	delete(updated.Extended, s3_constants.ExtLatestVersionFileNameKey)
	clearCachedVersionMetadata(updated.Extended)
	updated.Name = versionsObjectPath
	if err := s3a.conditionalUpdateEntryRouted(bucket, object, bucketDir, updated, expected); err != nil {
		switch status.Code(err) {
		case codes.FailedPrecondition:
			// A writer moved the pointer after this heal's snapshot; its
			// pointer stands.
			glog.V(1).Infof("%s: skipping pointer clear for %s/%s, live entry changed", caller, bucket, object)
		case codes.NotFound:
			// The .versions entry vanished; nothing left to clear.
			return true
		default:
			versioningHealWarningf("clear_failed", "bucket=%s key=%s caller=%s err=%v", bucket, object, caller, err)
		}
		return false
	}
	versioningHealInfof("healed", "bucket=%s key=%s mode=pointer_cleared caller=%s (orphan entries remain in .versions directory)", bucket, object, caller)
	return true
}

// ListObjectVersionsHandler handles the list object versions request
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectVersions.html
func (s3a *S3ApiServer) ListObjectVersionsHandler(w http.ResponseWriter, r *http.Request) {
	bucket, _ := s3_constants.GetBucketAndObject(r)
	glog.V(3).Infof("ListObjectVersionsHandler %s", bucket)

	if err := s3a.checkBucket(r, bucket); err != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, err)
		return
	}

	// Parse query parameters
	query := r.URL.Query()
	originalPrefix := query.Get("prefix") // Keep original prefix for response
	prefix := strings.TrimPrefix(originalPrefix, "/")
	// Note: prefix is used for filtering relative to bucket root, so no leading slash needed

	keyMarker := decodeListContinuationToken(query.Get("key-marker"))
	versionIdMarker := query.Get("version-id-marker")
	delimiter := query.Get("delimiter")
	if !validListParams(prefix, keyMarker) {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidArgument)
		return
	}

	encodingTypeUrl, errCode := parseEncodingType(query)
	if errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}
	maxKeys, errCode := parseMaxKeys(query.Get("max-keys"))
	if errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	// List versions
	result, err := s3a.listObjectVersions(bucket, prefix, keyMarker, versionIdMarker, delimiter, int(maxKeys))
	if err != nil {
		glog.Errorf("ListObjectVersionsHandler: %v", err)
		s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		return
	}

	// Set the original prefix in the response (not the normalized internal prefix)
	result.Prefix = originalPrefix
	if encodingTypeUrl {
		result.encodeURL()
	}

	glog.V(3).Infof("ListObjectVersionsHandler response: %+v", result)
	writeSuccessResponseXML(w, r, result)
}

// getLatestObjectVersion finds the latest version of an object by reading .versions directory metadata
func (s3a *S3ApiServer) getLatestObjectVersion(bucket, object string) (*filer_pb.Entry, error) {
	return s3a.doGetLatestObjectVersion(bucket, object, 8)
}

// lookupVersionsEntryWithRetry retries a .versions directory lookup, but only
// for errors that can change on retry (isRetryableFilerErr). A definitive
// NotFound is an answer, not a transient failure: retrying it walks the whole
// backoff ladder (12.7s at 8 attempts) before the caller's pre-versioning
// fallback gets to run, stalling every missing-key retention/tagging/ACL call.
func lookupVersionsEntryWithRetry(lookup func() (*filer_pb.Entry, error), maxRetries int) (entry *filer_pb.Entry, err error) {
	for attempt := 1; attempt <= maxRetries; attempt++ {
		entry, err = lookup()
		if err == nil || !isRetryableFilerErr(err) {
			return entry, err
		}

		if attempt < maxRetries {
			// Exponential backoff with higher base: 100ms, 200ms, 400ms, 800ms, 1600ms, 3200ms, 6400ms
			delay := time.Millisecond * time.Duration(100*(1<<(attempt-1)))
			time.Sleep(delay)
		}
	}
	return entry, err
}

// regularObjectWithoutVersionsDir answers a latest-version lookup for a key that
// has no .versions directory, which can happen for objects that existed before
// versioning was enabled: the regular (non-versioned) object, or a miss that
// wraps versionsErr.
func (s3a *S3ApiServer) regularObjectWithoutVersionsDir(bucket, normalizedObject string, versionsErr error) (*filer_pb.Entry, error) {
	glog.V(1).Infof("getLatestObjectVersion: no .versions directory for %s/%s (error: %v), checking for pre-versioning object", bucket, normalizedObject, versionsErr)

	regularEntry, regularErr := s3a.getObjectEntryRoutedByKey(bucket, normalizedObject)
	if regularErr != nil {
		if !isObjectEntryMiss(regularErr) {
			return nil, fmt.Errorf("failed to get regular object %s/%s: %w", bucket, normalizedObject, regularErr)
		}
		glog.V(1).Infof("getLatestObjectVersion: no pre-versioning object found for %s/%s (error: %v)", bucket, normalizedObject, regularErr)
		return nil, fmt.Errorf("failed to get %s/%s .versions directory and no regular object found: %w", bucket, normalizedObject, versionsErr)
	}
	if !isNullVersionObject(regularEntry, normalizedObject) {
		return nil, fmt.Errorf("no regular object found for %s/%s: %w", bucket, normalizedObject, filer_pb.ErrNotFound)
	}

	glog.V(1).Infof("getLatestObjectVersion: found pre-versioning object for %s/%s", bucket, normalizedObject)
	return regularEntry, nil
}

// doGetLatestObjectVersion resolves the latest real version or a matching regular-path
// null object, again when another write moved it meanwhile.
func (s3a *S3ApiServer) doGetLatestObjectVersion(bucket, object string, maxRetries int) (*filer_pb.Entry, error) {
	for range 5 {
		if entry, err := s3a.resolveLatestObjectVersion(bucket, object, maxRetries); !errors.Is(err, errLatestVersionChanged) {
			return entry, err
		}
	}
	return nil, fmt.Errorf("the latest version of %s/%s keeps changing", bucket, object)
}

func (s3a *S3ApiServer) resolveLatestObjectVersion(bucket, object string, maxRetries int) (*filer_pb.Entry, error) {
	// Normalize object path to ensure consistency with toFilerPath behavior
	normalizedObject := s3_constants.NormalizeObjectKey(object)

	bucketDir := s3a.bucketDir(bucket)
	versionsObjectPath := normalizedObject + s3_constants.VersionsFolder

	glog.V(1).Infof("doGetLatestObjectVersion: looking for latest version of %s/%s (normalized: %s, retries: %d)", bucket, object, normalizedObject, maxRetries)

	// Get the .versions directory entry to read latest version metadata with retry logic for filer consistency.
	// The pointer and the version files commit on the object's write owner, so
	// read them there ahead of replication.
	versionsEntry, err := lookupVersionsEntryWithRetry(func() (*filer_pb.Entry, error) {
		return s3a.getObjectScopedEntryRoutedByKey(bucket, normalizedObject, bucketDir, versionsObjectPath)
	}, maxRetries)

	if err != nil {
		// Only a genuine miss means "no .versions directory" and earns the
		// pre-versioning fallback; a failed lookup says nothing about the dir.
		if !isObjectEntryMiss(err) {
			return nil, fmt.Errorf("failed to get %s/%s .versions directory: %w", bucket, normalizedObject, err)
		}
		return s3a.regularObjectWithoutVersionsDir(bucket, normalizedObject, err)
	}
	if !versionsEntry.IsDirectory {
		// The object "<key>.versions".
		return s3a.regularObjectWithoutVersionsDir(bucket, normalizedObject, filer_pb.ErrNotFound)
	}

	// Check if directory has latest version metadata - retry if missing due to race condition
	if versionsEntry.Extended == nil {
		// Retry a few times to handle the race condition where directory exists but metadata is not yet written
		metadataRetries := 3
		for metaAttempt := 1; metaAttempt <= metadataRetries; metaAttempt++ {
			// Small delay and re-read the directory
			time.Sleep(time.Millisecond * 100)
			versionsEntry, err = s3a.getObjectScopedEntryRoutedByKey(bucket, normalizedObject, bucketDir, versionsObjectPath)
			if err != nil {
				// A concurrent delete can remove the directory between the
				// two reads: same answer as finding no directory at first.
				if isObjectEntryMiss(err) {
					return s3a.regularObjectWithoutVersionsDir(bucket, normalizedObject, err)
				}
				return nil, fmt.Errorf("failed to re-read %s/%s .versions directory: %w", bucket, normalizedObject, err)
			}

			if versionsEntry.Extended != nil {
				break
			}
		}

		// No pointer after retries — the null object (pre/suspended versioning)
		// wins if present; otherwise rescan in case the pointer was lost.
		if versionsEntry.Extended == nil {
			glog.V(2).Infof("getLatestObjectVersion: no Extended metadata in .versions directory for %s/%s after retries, attempting rescan", bucket, object)
			return s3a.recoverLatestVersionWithoutPointer(bucket, normalizedObject, versionsEntry)
		}
	}

	if !hasLatestVersionPointer(versionsEntry) {
		// No usable pointer (suspended/all-deleted, or pointer lost/empty). The
		// null object wins if present; otherwise rescan in case version files remain.
		glog.V(2).Infof("getLatestObjectVersion: no usable latest-version pointer for %s/%s, recovering", bucket, object)
		return s3a.recoverLatestVersionWithoutPointer(bucket, normalizedObject, versionsEntry)
	}

	latestVersionId := string(versionsEntry.Extended[s3_constants.ExtLatestVersionIdKey])
	latestVersionFile := s3_constants.LatestVersionFileName(versionsEntry.Extended)

	glog.V(2).Infof("getLatestObjectVersion: found latest version %s (file: %s) for %s/%s", latestVersionId, latestVersionFile, bucket, object)

	// Get the actual latest version file entry
	latestVersionPath := versionsObjectPath + "/" + latestVersionFile
	latestVersionEntry, err := s3a.getObjectScopedEntryRoutedByKey(bucket, normalizedObject, bucketDir, latestVersionPath)
	if err != nil {
		// The pointer refers to a version file that no longer exists. Rather than
		// surfacing a hard error that requires manual repair, rescan the .versions
		// directory and self-heal the pointer to whatever remains.
		if errors.Is(err, filer_pb.ErrNotFound) || status.Code(err) == codes.NotFound {
			healed, healErr := s3a.healStaleLatestVersionPointer(bucket, normalizedObject, versionsEntry, latestVersionFile)
			if healErr == nil {
				return healed, nil
			}
			return nil, fmt.Errorf("stale latest-version pointer for %s/%s (file %s) could not self-heal: %w", bucket, normalizedObject, latestVersionFile, healErr)
		}
		return nil, fmt.Errorf("failed to get latest version file %s: %w", latestVersionPath, err)
	}
	if versionIdFromEntry(latestVersionEntry) == "" {
		// The pointer names the object of another key.
		return s3a.recoverLatestVersionWithoutPointer(bucket, normalizedObject, versionsEntry)
	}

	return attachResolvedVersionId(latestVersionEntry, latestVersionId), nil
}

// attachResolvedVersionId stamps the resolved id on a versioned child that
// predates the version-id attribute, so readers see the id the pointer or the
// rescan already recovered without re-deriving it from the file name.
func attachResolvedVersionId(entry *filer_pb.Entry, versionId string) *filer_pb.Entry {
	if entry == nil || versionId == "" {
		return entry
	}
	if entry.Extended == nil {
		entry.Extended = make(map[string][]byte)
	}
	if len(entry.Extended[s3_constants.ExtVersionIdKey]) == 0 {
		entry.Extended[s3_constants.ExtVersionIdKey] = []byte(versionId)
	}
	return entry
}

// hasLatestVersionPointer reports whether a .versions entry names a latest version.
func hasLatestVersionPointer(versionsEntry *filer_pb.Entry) bool {
	extended := versionsEntry.GetExtended()
	return len(extended[s3_constants.ExtLatestVersionIdKey]) > 0 && s3_constants.LatestVersionFileName(extended) != ""
}

// storesLatestVersionFile reports whether a .versions entry stores a latest pointer,
// be it one that names no file of the folder. Only without any does the null version
// count as the latest whatever its time.
func storesLatestVersionFile(versionsEntry *filer_pb.Entry) bool {
	return len(versionsEntry.GetExtended()[s3_constants.ExtLatestVersionFileNameKey]) > 0
}

// deleteMarkerIsLatest reports whether a .versions entry records a delete marker as the
// latest version. What is cached beside a name that is no file of the folder is void.
func deleteMarkerIsLatest(versionsEntry *filer_pb.Entry) bool {
	extended := versionsEntry.GetExtended()
	return string(extended[s3_constants.ExtLatestVersionIsDeleteMarker]) == "true" &&
		(!storesLatestVersionFile(versionsEntry) || s3_constants.LatestVersionFileName(extended) != "")
}

// recoverLatestVersionWithoutPointer handles a .versions directory that exists
// but has no usable latest-version pointer. An absent pointer is the legitimate
// signal that a pre-versioning or suspended-versioning "null" object at the
// regular path is current, so that object wins; only when it is absent do we
// rescan .versions/ to rebuild a pointer lost while real version files remain.
func (s3a *S3ApiServer) recoverLatestVersionWithoutPointer(bucket, normalizedObject string, versionsEntry *filer_pb.Entry) (*filer_pb.Entry, error) {
	regularEntry, regularErr := s3a.getObjectEntryRoutedByKey(bucket, normalizedObject)
	if regularErr != nil && !isObjectEntryMiss(regularErr) {
		// The null object may well be there: rescanning would make an older version current.
		return nil, fmt.Errorf("failed to get null version of %s/%s: %w", bucket, normalizedObject, regularErr)
	}
	if regularErr == nil && isNullVersionObject(regularEntry, normalizedObject) {
		if !storesLatestVersionFile(versionsEntry) || nullVersionIsLatest(versionsEntry) {
			return regularEntry, nil
		}
		// The pointer names no version of this key, which says nothing about the null object.
		latest, _, _, _, err := scanLatestVersionEntry(s3a.objectScopedLister(bucket, normalizedObject), s3a.toFilerPath(bucket, normalizedObject+s3_constants.VersionsFolder))
		if err != nil {
			return nil, err
		}
		if nullObjectWins(regularEntry, latest) {
			return regularEntry, nil
		}
	}

	// No current null object — the pointer may have been lost while version files
	// remain. Rescan to rebuild it, propagating transient rescan failures
	// instead of masking them as a not-found miss.
	healed, healErr := s3a.healStaleLatestVersionPointer(bucket, normalizedObject, versionsEntry, "")
	if healErr == nil {
		return healed, nil
	}
	if !errors.Is(healErr, filer_pb.ErrNotFound) && status.Code(healErr) != codes.NotFound {
		return nil, healErr
	}

	return nil, fmt.Errorf("no version metadata in .versions directory and no regular object found for %s/%s: %w", bucket, normalizedObject, filer_pb.ErrNotFound)
}

// VersionIdFromEntry exposes versionIdFromEntry to callers outside this
// package that resolve version files the same way (e.g. filer.backup's
// flattener rescanning .versions).
func VersionIdFromEntry(entry *filer_pb.Entry) string {
	return versionIdFromEntry(entry)
}

// SelectLatestVersionId exposes selectLatestVersion's ordering to callers
// outside this package that rescan .versions without writing a pointer.
func SelectLatestVersionId(entries []*filer_pb.Entry) string {
	_, versionId, _, _ := selectLatestVersion(entries)
	return versionId
}

// versionIdFromEntry returns a .versions child entry's version id, or "" for the
// object of another key.
func versionIdFromEntry(entry *filer_pb.Entry) string {
	if entry == nil || entry.IsDirectory {
		return ""
	}
	return s3lifecycle.VersionIDOfFile(entry.Name, entry.Extended)
}

// latestVersionScan finds the newest version of a .versions folder, whatever the
// order and the pages of its listing. The ids tell which one that is, except for the
// delete marker that is the null version: only its time does. A comparison that mixes
// the two is not transitive, so the marker is kept apart until all entries are seen.
type latestVersionScan struct {
	version, nullMarker *filer_pb.Entry
}

func (s *latestVersionScan) add(entries ...*filer_pb.Entry) {
	for _, entry := range entries {
		switch versionId := versionIdFromEntry(entry); {
		case versionId == "":
		case versionId == "null":
			s.nullMarker = entry
		case s.version == nil || compareVersionIds(versionId, versionIdFromEntry(s.version)) < 0:
			s.version = entry
		}
	}
}

// latest returns the newest of the entries added, or nil. The times are in seconds:
// at a tie the null version is the older one.
func (s *latestVersionScan) latest() (latestEntry *filer_pb.Entry, latestVersionId, latestVersionFileName string, isDeleteMarker bool) {
	latestEntry = s.version
	if s.nullMarker != nil && (latestEntry == nil || s.nullMarker.GetAttributes().GetMtime() > latestEntry.GetAttributes().GetMtime()) {
		latestEntry = s.nullMarker
	}
	if latestEntry == nil {
		return nil, "", "", false
	}
	return latestEntry, versionIdFromEntry(latestEntry), latestEntry.Name, string(latestEntry.Extended[s3_constants.ExtDeleteMarkerKey]) == "true"
}

// selectLatestVersion returns the chronologically newest entry with a version
// id, including delete markers. isDeleteMarker reflects whether the selected
// entry is a delete marker. Returns nil for latestEntry when the directory
// contains no version entries (see versionIdFromEntry for what qualifies).
//
// This is the correct selector for the self-heal path: the .versions pointer
// tracks the current-version-regardless-of-type (see createDeleteMarker), and
// promoting a delete marker keeps S3 semantics — downstream handlers observe
// ExtDeleteMarkerKey on the returned entry and respond with NoSuchKey.
func selectLatestVersion(entries []*filer_pb.Entry) (latestEntry *filer_pb.Entry, latestVersionId, latestVersionFileName string, isDeleteMarker bool) {
	var scan latestVersionScan
	scan.add(entries...)
	return scan.latest()
}

// entryLister is the shared signature of s3a.list and versionCollector.list.
type entryLister func(parentDirectoryPath, prefix, startFrom string, inclusive bool, limit uint32) (entries []*filer_pb.Entry, isLast bool, err error)

// scanLatestVersionEntry paginates a .versions/ directory and returns the
// chronologically newest version entry (including delete markers; see
// selectLatestVersion). A single-shot list would miss the true latest when
// old-format (raw timestamp) version ids spill past one page, since filesystem
// order is lexicographic-ascending = oldest-first for that format. latestEntry
// is nil when the directory holds no version entries.
func (s3a *S3ApiServer) scanLatestVersionEntry(versionsDir string) (latestEntry *filer_pb.Entry, latestVersionId, latestVersionFileName string, isDeleteMarker bool, err error) {
	return scanLatestVersionEntry(s3a.list, versionsDir)
}

// objectScopedLister binds listObjectScopedEntriesRoutedByKey to an object so a
// .versions scan reads where the object's writes commit, ahead of replication.
func (s3a *S3ApiServer) objectScopedLister(bucket, object string) entryLister {
	return func(parentDirectoryPath, prefix, startFrom string, inclusive bool, limit uint32) ([]*filer_pb.Entry, bool, error) {
		return s3a.listObjectScopedEntriesRoutedByKey(bucket, object, parentDirectoryPath, prefix, startFrom, inclusive, limit)
	}
}

func scanLatestVersionEntry(list entryLister, versionsDir string) (latestEntry *filer_pb.Entry, latestVersionId, latestVersionFileName string, isDeleteMarker bool, err error) {
	var scan latestVersionScan
	startFrom := ""
	for {
		entries, isLast, listErr := list(versionsDir, "", startFrom, false, filer.PaginationSize)
		if listErr != nil {
			return nil, "", "", false, fmt.Errorf("list %s: %w", versionsDir, listErr)
		}
		scan.add(entries...)
		if isLast || len(entries) == 0 {
			latestEntry, latestVersionId, latestVersionFileName, isDeleteMarker = scan.latest()
			return
		}
		startFrom = entries[len(entries)-1].Name
	}
}

// healStaleLatestVersionPointer is invoked when the .versions directory metadata
// points to a version file that no longer exists. It paginates the directory,
// picks the chronologically newest remaining entry (content version or delete
// marker), updates the directory pointer metadata best-effort — atomically
// guarded by an IF_ENTRY_EQUAL precondition, so a pointer a concurrent writer
// advanced in the meantime is left alone — and returns the rescanned entry. When
// the pointer moved since versionsEntry was read, it is errLatestVersionChanged:
// the rescanned entry may be older than what is current.
// The pointer is set only when the write owner itself names the same entry; when
// it names another one, that one is returned.
// Downstream handlers detect ExtDeleteMarkerKey on the returned entry and
// render NoSuchKey, so promoting a delete marker preserves correct S3
// semantics. If no version-tagged entry remains an error is returned and the
// caller surfaces it as not found.
func (s3a *S3ApiServer) healStaleLatestVersionPointer(bucket, normalizedObject string, versionsEntry *filer_pb.Entry, stalePointerFile string) (*filer_pb.Entry, error) {
	bucketDir := s3a.bucketDir(bucket)
	versionsObjectPath := normalizedObject + s3_constants.VersionsFolder
	versionsDir := bucketDir + "/" + versionsObjectPath

	versioningHealWarningf("surfaced", "bucket=%s key=%s missing_file=%s rescanning=%s", bucket, normalizedObject, stalePointerFile, versionsDir)

	// Paginate through all version entries and keep a running best candidate.
	// A single-shot list would miss the true latest when old-format (raw
	// timestamp) version ids spill past one page, since filesystem order is
	// lexicographic-ascending = oldest-first for that format.
	//
	// Pick the chronologically newest entry regardless of type. Promoting a
	// delete marker is correct: S3 semantics treat it as the current version
	// and the caller renders NoSuchKey (with x-amz-delete-marker) from the
	// returned entry. Restricting to content versions here would "undelete"
	// the object by promoting an older content version over a newer marker.
	latestEntry, latestVersionId, latestVersionFileName, isDeleteMarker, scanErr := scanLatestVersionEntry(s3a.objectScopedLister(bucket, normalizedObject), versionsDir)
	if scanErr != nil {
		return nil, scanErr
	}

	// The repair commits on the write owner, while the reads above may have
	// failed over to a filer that lags behind it, so from here on only the
	// owner is asked.
	owner := s3a.routableWriteOwner(bucket, normalizedObject)
	var liveEntry *filer_pb.Entry
	var liveErr error
	if owner == "" {
		liveEntry, liveErr = s3a.getEntry(bucketDir, versionsObjectPath)
	} else {
		liveEntry, liveErr = s3a.lookupEntryOnOwner(owner, bucketDir, versionsObjectPath)
	}
	if latestEntry != nil && liveErr == nil && latestVersionMoved(versionsEntry, liveEntry) {
		versioningHealInfof("abandoned", "bucket=%s key=%s mode=pointer_moved live_id=%s", bucket, normalizedObject, string(liveEntry.Extended[s3_constants.ExtLatestVersionIdKey]))
		return nil, errLatestVersionChanged
	}

	if stalePointerFile != "" && versionPointerGraceLeft(versionsEntry) > 0 {
		versioningHealInfof("deferred", "bucket=%s key=%s mode=recent_pointer missing_file=%s", bucket, normalizedObject, stalePointerFile)
		if latestEntry == nil {
			return nil, fmt.Errorf("%w: no remaining version in %s", filer_pb.ErrNotFound, versionsDir)
		}
		return attachResolvedVersionId(latestEntry, latestVersionId), nil
	}

	if latestEntry == nil {
		var ownerEntry *filer_pb.Entry
		if owner != "" && liveErr == nil {
			ownerEntry, _, liveErr = s3a.latestVersionOnOwner(owner, bucket, normalizedObject, !storesLatestVersionFile(liveEntry))
		}
		if ownerEntry != nil {
			versioningHealInfof("abandoned", "bucket=%s key=%s mode=owner_not_empty", bucket, normalizedObject)
			return ownerEntry, nil
		}
		// With or without a pointer: filer.sync can store the directory before
		// its first version file and before the pointer.
		if liveErr != nil || versionPointerGraceLeft(liveEntry) > 0 {
			versioningHealInfof("deferred", "bucket=%s key=%s mode=recent_commit_empty missing_file=%s err=%v", bucket, normalizedObject, stalePointerFile, liveErr)
			return nil, fmt.Errorf("%w: no remaining version in %s", filer_pb.ErrNotFound, versionsDir)
		}
		// No version remains: remove the residue directory outright so future
		// reads take the clean ErrNotFound path instead of re-entering this
		// self-heal (and its rescan + surfaced warning) on every request. The
		// non-recursive rm makes this safe against a concurrent PUT — a new
		// child fails the rm, and a directory removed just before that PUT's
		// version file lands is recreated by the create's parent handling.
		if rmErr := s3a.removeEmptyVersionsDir(context.Background(), owner, bucket, normalizedObject, liveEntry, storesLatestVersionFile(liveEntry)); rmErr == nil {
			versioningHealInfof("healed", "bucket=%s key=%s mode=empty_dir_removed", bucket, normalizedObject)
		} else if errors.Is(rmErr, errVersionsPathUnsettled) {
			versioningHealInfof("deferred", "bucket=%s key=%s mode=path_unsettled err=%v", bucket, normalizedObject, rmErr)
		} else {
			// Orphan entries (files in .versions/ that lack the version-id
			// extended attribute) block the teardown and remain in place for an
			// operator; fall back to clearing the stale pointer so reads at
			// least short-circuit. From the S3 API perspective the object is
			// correctly absent either way.
			s3a.clearStaleLatestVersionPointer(bucket, normalizedObject, bucketDir, versionsObjectPath, versionsEntry, "healStaleLatestVersionPointer")
		}
		// Wrap filer_pb.ErrNotFound so callers can distinguish genuine
		// object-absence (nothing left to promote) from scan failures
		// (I/O errors during list) via errors.Is.
		return nil, fmt.Errorf("%w: no remaining version in %s", filer_pb.ErrNotFound, versionsDir)
	}

	latestEntry = attachResolvedVersionId(latestEntry, latestVersionId)

	// The persist is CAS-style (mirroring clearStaleLatestVersionPointer) so a
	// stale repair cannot supersede a concurrent writer: the rescan takes time,
	// during which a PUT or delete may have atomically advanced the pointer on
	// the owner filer. The live .versions entry, whose pointer was still the one
	// this heal observed, is the precondition. Write the live Extended map so
	// fields a concurrent writer updated are preserved.
	if liveErr != nil {
		// The directory is gone (e.g. a concurrent delete's teardown) or the
		// owner cannot be asked: nothing to repair now, and this read still
		// returns the scanned entry.
		versioningHealInfof("abandoned", "bucket=%s key=%s mode=versions_dir_unread err=%v", bucket, normalizedObject, liveErr)
		return latestEntry, nil
	}
	if stalePointerFile != "" && versionPointerGraceLeft(liveEntry) > 0 {
		versioningHealInfof("deferred", "bucket=%s key=%s mode=recent_commit missing_file=%s", bucket, normalizedObject, stalePointerFile)
		return latestEntry, nil
	}

	// Asked after the re-fetch, so that a later write fails the precondition.
	if owner != "" {
		ownerEntry, ownerFile, ownerErr := s3a.latestVersionOnOwner(owner, bucket, normalizedObject, !storesLatestVersionFile(liveEntry))
		if ownerErr != nil {
			versioningHealInfof("deferred", "bucket=%s key=%s mode=owner_unconfirmed err=%v", bucket, normalizedObject, ownerErr)
			return latestEntry, nil
		}
		if ownerFile != latestVersionFileName {
			versioningHealInfof("abandoned", "bucket=%s key=%s mode=owner_differs file=%s owner_file=%s", bucket, normalizedObject, latestVersionFileName, ownerFile)
			if ownerEntry != nil {
				return ownerEntry, nil
			}
			return latestEntry, nil
		}
	}

	// Clone the live image before any mutation so the precondition compares
	// against exactly what the filer stores (nil and empty Extended maps are
	// not proto-equal).
	expected := proto.Clone(liveEntry).(*filer_pb.Entry)
	updated := proto.Clone(liveEntry).(*filer_pb.Entry)
	if updated.Extended == nil {
		updated.Extended = make(map[string][]byte)
	}
	updated.Name = versionsObjectPath
	updated.Extended[s3_constants.ExtLatestVersionIdKey] = []byte(latestVersionId)
	updated.Extended[s3_constants.ExtLatestVersionFileNameKey] = []byte(latestVersionFileName)
	setCachedListMetadata(updated, latestEntry)

	updateErr := s3a.conditionalUpdateEntryRouted(bucket, normalizedObject, bucketDir, updated, expected)
	switch {
	case updateErr == nil:
		versioningHealInfof("healed", "bucket=%s key=%s mode=pointer_repaired new_version=%s file=%s delete_marker=%v", bucket, normalizedObject, latestVersionId, latestVersionFileName, isDeleteMarker)
	case status.Code(updateErr) == codes.FailedPrecondition, status.Code(updateErr) == codes.NotFound:
		// The filer refused the stale repair: the live entry changed between
		// the re-fetch and the persist, so the winner's pointer stands.
		versioningHealInfof("abandoned", "bucket=%s key=%s mode=entry_changed err=%v", bucket, normalizedObject, updateErr)
	default:
		// Persisting the repair is best-effort. Surface a warning but still
		// return the rescanned entry so the read succeeds; a subsequent write
		// on the object will persist a fresh pointer.
		versioningHealWarningf("heal_persist_failed", "bucket=%s key=%s err=%v (returning rescanned entry)", bucket, normalizedObject, updateErr)
	}
	return latestEntry, nil
}

// latestVersionMoved reports whether the latest version changed between two reads of a
// .versions entry. The null version and its marker come and go under the same names, so
// with those only the commit tells.
func latestVersionMoved(read, live *filer_pb.Entry) bool {
	readId := string(read.Extended[s3_constants.ExtLatestVersionIdKey])
	return readId != string(live.Extended[s3_constants.ExtLatestVersionIdKey]) ||
		string(read.Extended[s3_constants.ExtLatestVersionFileNameKey]) != string(live.Extended[s3_constants.ExtLatestVersionFileNameKey]) ||
		(readId == "" || readId == "null") && read.CommitTsNs != live.CommitTsNs
}

// storeVersionsEntry writes back the .versions entry a caller read and changed. An
// object stored at that path keeps its body.
func (s3a *S3ApiServer) storeVersionsEntry(ctx context.Context, bucketDir, versionsObjectPath string, versionsEntry *filer_pb.Entry) error {
	return s3a.mkFile(ctx, bucketDir, versionsObjectPath, versionsEntry.Chunks, func(updatedEntry *filer_pb.Entry) {
		updatedEntry.IsDirectory = true
		updatedEntry.Extended = versionsEntry.Extended
		updatedEntry.Attributes = versionsEntry.Attributes
		updatedEntry.Chunks = versionsEntry.Chunks
		updatedEntry.Content = versionsEntry.Content
		updatedEntry.RemoteEntry = versionsEntry.RemoteEntry
		updatedEntry.WormEnforcedAtTsNs = versionsEntry.WormEnforcedAtTsNs
	})
}

// errNotVersionsFolder answers the removal of an entry that is an object of its own.
var errNotVersionsFolder = errors.New("an object is stored at the path of the .versions directory")

// errVersionsPathUnsettled answers the removal of a .versions directory while the write
// owner of its path has an object there, or cannot tell. Any write here would replace it.
var errVersionsPathUnsettled = errors.New("the path of the .versions directory may have an object on another filer")

// rmVersionsDir removes the .versions directory a version was just deleted from.
func (s3a *S3ApiServer) rmVersionsDir(ctx context.Context, bucket, object string) error {
	bucketDir := s3a.bucketDir(bucket)
	for attempt := 1; ; attempt++ {
		entry, err := s3a.getEntry(bucketDir, object+s3_constants.VersionsFolder)
		if err != nil {
			if isObjectEntryMiss(err) {
				return nil
			}
			return err
		}
		err = s3a.removeEmptyVersionsDir(ctx, "", bucket, object, entry, true)
		if status.Code(err) != codes.FailedPrecondition || attempt >= directoryMarkerRemoveAttempts {
			return err
		}
	}
}

// rmNotModified removes the file or empty folder name in dir on a filer without
// transactions, which keeps it, without an error, when it was modified later than
// read. A filer that knows no nanoseconds goes by the second.
func (s3a *S3ApiServer) rmNotModified(ctx context.Context, dir, name string, read *filer_pb.Entry) error {
	mtime := time.Unix(read.GetAttributes().GetMtime(), int64(read.GetAttributes().GetMtimeNs()))
	return retryFilerOp(ctx, "rm "+dir+"/"+name, func() error {
		return s3a.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
			resp, err := client.DeleteEntry(ctx, &filer_pb.DeleteEntryRequest{
				Directory: dir, Name: name, IsDeleteData: true, IfNotModifiedAfter: read.GetAttributes().GetMtime(),
				IfNotModifiedAfterNs: mtime.UnixNano(),
			})
			if err != nil {
				return err
			}
			if resp.Error != "" {
				return filer.DeleteEntryError(resp.Error)
			}
			return nil
		})
	})
}

// removeEmptyVersionsDir removes a .versions directory that holds no entries, while it
// is still as read: an object written at its path since then stays. With an owner it is
// removed there: a removal on a filer that lags behind would replicate and take the
// owner's version files with it. A marker "<object>.versions/" commits on the write owner
// of its own path, so when that is another filer, it is asked too, under the marker's lock.
func (s3a *S3ApiServer) removeEmptyVersionsDir(ctx context.Context, owner pb.ServerAddress, bucket, object string, read *filer_pb.Entry, heldVersion bool) error {
	if !read.IsVersionsFolder(heldVersion) {
		return errNotVersionsFolder
	}
	versionsKey := object + s3_constants.VersionsFolder
	dir, name := util.NewFullPath(s3a.bucketDir(bucket), versionsKey).DirAndName()
	pathOwner := s3a.routableWriteOwner(bucket, versionsKey)
	if prior := s3a.priorWriteOwner(bucket, versionsKey); prior != "" {
		return fmt.Errorf("%w: %s hands over to %s", errVersionsPathUnsettled, prior, pathOwner)
	}
	if pathOwner == "" || pathOwner == owner {
		return s3a.removeVersionsDirAsRead(ctx, owner, bucket, object, dir, name, read)
	}
	// Reads come here for a folder that other keys are in: do not queue them on the lock.
	children, _, err := s3a.listObjectScopedEntriesRoutedByKey(bucket, object, dir+"/"+name, "", "", false, 1)
	if err != nil {
		return err
	}
	if len(children) > 0 {
		return filer.ErrNonEmptyFolder
	}
	checkPathOwner := func() error {
		stored, lookupErr := s3a.lookupEntryOnOwner(pathOwner, dir, name)
		if lookupErr != nil && !isObjectEntryMiss(lookupErr) {
			return fmt.Errorf("%w: %v", errVersionsPathUnsettled, lookupErr)
		}
		if lookupErr == nil && !stored.IsVersionsFolder(heldVersion) {
			return errVersionsPathUnsettled
		}
		return nil
	}
	// The path owner hosts the lock too: waiting for the lock of one that is down
	// would hold up the read for many seconds.
	if err = checkPathOwner(); err != nil {
		return err
	}
	err = errVersionsPathUnsettled
	s3a.withObjectWriteLock(bucket, versionsKey, nil, func() s3err.ErrorCode {
		// The path can have got another owner during the wait for the lock.
		if s3a.routableWriteOwner(bucket, versionsKey) != pathOwner || s3a.priorWriteOwner(bucket, versionsKey) != "" {
			return s3err.ErrNone
		}
		if err = checkPathOwner(); err == nil {
			err = s3a.removeVersionsDirAsRead(ctx, owner, bucket, object, dir, name, read)
		}
		return s3err.ErrNone
	})
	return err
}

// removeVersionsDirAsRead removes the .versions directory dir/name of object while it is
// still as read.
func (s3a *S3ApiServer) removeVersionsDirAsRead(ctx context.Context, owner pb.ServerAddress, bucket, object, dir, name string, read *filer_pb.Entry) error {
	req := &filer_pb.ObjectTransactionRequest{
		RequestId:    uuid.NewString(),
		LockKey:      s3a.toFilerPath(bucket, object),
		ConditionKey: dir + "/" + name,
		Condition:    entryUnchanged(read),
		Mutations:    []*filer_pb.ObjectMutation{{Type: filer_pb.ObjectMutation_DELETE, Directory: dir, Name: name, IsDeleteData: true}},
	}
	var resp *filer_pb.ObjectTransactionResponse
	var err error
	if owner != "" {
		req.RouteKey = s3a.objectRouteKey(bucket, object)
		resp, err = s3a.objectTxnOnFiler(context.Background(), owner, req)
	} else {
		err = s3a.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) (err error) {
			resp, err = sendObjectTransaction(ctx, client, req)
			return err
		})
		if errors.Is(err, errNoObjectTransaction) {
			return s3a.rmNotModified(ctx, dir, name, read)
		}
	}
	if err == nil && ownerRefusedNonEmpty(resp) {
		return filer.ErrNonEmptyFolder
	}
	_, err = patchAnswer(resp, err)
	return err
}

// lookupEntryOnOwner reads dir/name on the write owner alone, without failover,
// and fails at once while the owner is skipped as unreachable.
func (s3a *S3ApiServer) lookupEntryOnOwner(owner pb.ServerAddress, dir, name string) (*filer_pb.Entry, error) {
	if s3a.ownerRecentlyUnreachable(owner) {
		return nil, errFilerConnNotReady
	}
	ctx, cancel := s3a.routedProbeContext(owner)
	defer cancel()
	return s3a.lookupEntryOnFiler(ctx, owner, dir, name)
}

// nullVersionOnOwner reads the null version on the write owner alone, asking it
// even while reads skip it as unreachable.
func (s3a *S3ApiServer) nullVersionOnOwner(owner pb.ServerAddress, bucket, object string) (*filer_pb.Entry, error) {
	normalizedObject := s3_constants.NormalizeObjectKey(object)
	dir, name := util.NewFullPath(s3a.bucketDir(bucket), normalizedObject).DirAndName()
	ctx, cancel := s3a.routedProbeContext(owner)
	defer cancel()
	entry, err := s3a.lookupEntryOnFiler(ctx, owner, dir, name)
	if err != nil {
		return nil, err
	}
	if !isNullVersionObject(entry, normalizedObject) {
		return nil, filer_pb.ErrNotFound
	}
	return entry, nil
}

// latestVersionOnOwner asks the write owner alone for the current version of an
// object without a usable latest pointer: the null object, unless nullCounts is
// false, or else the newest version file. versionFile is empty for the null
// object, and entry is nil when the owner has neither.
func (s3a *S3ApiServer) latestVersionOnOwner(owner pb.ServerAddress, bucket, normalizedObject string, nullCounts bool) (entry *filer_pb.Entry, versionFile string, err error) {
	bucketDir := s3a.bucketDir(bucket)
	if nullCounts {
		dir, name := util.NewFullPath(bucketDir, normalizedObject).DirAndName()
		nullEntry, nullErr := s3a.lookupEntryOnOwner(owner, dir, name)
		if nullErr != nil && !isObjectEntryMiss(nullErr) {
			return nil, "", nullErr
		}
		if nullErr == nil && isNullVersionObject(nullEntry, normalizedObject) {
			return nullEntry, "", nil
		}
	}
	listOnOwner := func(parentDirectoryPath, prefix, startFrom string, inclusive bool, limit uint32) (entries []*filer_pb.Entry, isLast bool, err error) {
		ctx, answered, cancel := s3a.routedLookupContext(owner)()
		defer cancel()
		err = pb.WithGrpcFilerClient(false, 0, owner, s3a.option.GrpcDialOption, security.FilerAdminToken, func(client filer_pb.SeaweedFilerClient) error {
			return filer_pb.SeaweedList(ctx, answeringClient{client, answered}, parentDirectoryPath, prefix, func(entry *filer_pb.Entry, isLastEntry bool) error {
				entries = append(entries, entry)
				isLast = isLastEntry
				return nil
			}, startFrom, inclusive, limit)
		})
		return entries, isLast, err
	}
	entry, versionId, versionFile, _, err := scanLatestVersionEntry(listOnOwner, bucketDir+"/"+normalizedObject+s3_constants.VersionsFolder)
	if err != nil {
		return nil, "", err
	}
	return attachResolvedVersionId(entry, versionId), versionFile, nil
}

// staleVersionPointerGrace leaves a recently minted or recently stored pointer
// as it is: its file can still be on its way, e.g. when filer.sync applies the
// .versions directory before the version file, and a local removal or repair
// then would replicate back and delete or roll back the version on the peer.
const staleVersionPointerGrace = 10 * time.Minute

// versionPointerGraceLeft returns how much of the grace the pointer has left;
// zero means its version file is overdue. The grace runs from the later of the
// version's mint, stamped by the minting cluster, and the local commit of the
// .versions entry, so neither a clock ahead of the minting cluster nor a sync
// backlog ends it before the file could arrive.
func versionPointerGraceLeft(versionsEntry *filer_pb.Entry) time.Duration {
	var left time.Duration
	for _, ts := range []int64{
		getVersionTimestamp(string(versionsEntry.GetExtended()[s3_constants.ExtLatestVersionIdKey])),
		versionsEntry.GetCommitTsNs(),
	} {
		if ts > 0 {
			left = max(left, staleVersionPointerGrace-time.Since(time.Unix(0, ts)))
		}
	}
	return min(left, staleVersionPointerGrace)
}

// conditionalUpdateEntryRouted persists the repair on the object's write
// owner — the filer the heal read from — via an ObjectTransaction carrying
// the object's route key. A conditioned UpdateEntry would instead route by
// the .versions path's own key, which can hash to a different filer, leaving
// the pointer on the owner the reads consult unchanged. The IF_ENTRY_EQUAL
// clause keeps the CAS semantics; a precondition failure or a missing entry
// both surface as FailedPrecondition, matching what the callers map.
// The lock goes on the object path — the lock version writes and deletes
// serialize on — while condition_key keeps the check on the .versions entry,
// so the repair cannot pass its precondition and then apply over a pointer a
// writer advanced in between.
func (s3a *S3ApiServer) conditionalUpdateEntryRouted(bucket, object, directory string, entry, expected *filer_pb.Entry) error {
	owner := s3a.routableWriteOwner(bucket, object)
	if owner == "" {
		_, err := s3a.conditionalUpdateEntry(context.Background(), directory, entry, expected)
		return err
	}
	_, err := patchAnswer(s3a.objectTxnOnFiler(context.Background(), owner, &filer_pb.ObjectTransactionRequest{
		LockKey:      s3a.toFilerPath(bucket, object),
		RouteKey:     s3a.objectRouteKey(bucket, object),
		ConditionKey: string(util.NewFullPath(directory, entry.Name)),
		Condition:    entryUnchanged(expected),
		Mutations:    []*filer_pb.ObjectMutation{extendedPatch(directory, expected, entry)},
	}))
	return err
}

// conditionalUpdateEntry persists entry only while the stored image still
// equals expected: the filer evaluates IF_ENTRY_EQUAL under the entry's path
// lock, and conditional writes route to the owner filer, so a writer
// committing between the caller's snapshot and this update fails the
// precondition instead of being rolled back. FailedPrecondition and NotFound
// are authoritative replies, not transport failures — they return without
// retrying or marking the filer down. Once ctx ends no other filer is tried.
// The answer has no metadata event if entry changed nothing.
func (s3a *S3ApiServer) conditionalUpdateEntry(ctx context.Context, directory string, entry, expected *filer_pb.Entry) (resp *filer_pb.UpdateEntryResponse, err error) {
	req := &filer_pb.UpdateEntryRequest{
		Directory: directory,
		Entry:     entry,
		Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{
			Kind:          filer_pb.WriteCondition_IF_ENTRY_EQUAL,
			ExpectedEntry: expected,
		}}},
	}
	var conditionErr error
	update := func(client filer_pb.SeaweedFilerClient) error {
		updated, err := filer_pb.UpdateEntryWithResponse(context.Background(), client, req)
		if wrapped := errors.Unwrap(err); wrapped != nil {
			// The helper wraps the RPC error ("UpdateEntry: %w"); unwrap so
			// the status code below survives the wrapping.
			err = wrapped
		}
		switch status.Code(err) {
		case codes.OK:
			resp = updated
			return nil
		case codes.FailedPrecondition, codes.NotFound:
			conditionErr = err
			return nil
		default:
			return err
		}
	}
	if err := s3a.withFilerClient(ctx, false, update); err != nil {
		return nil, err
	}
	return resp, conditionErr
}

// getLatestVersionEntryFromDirectoryEntry creates a logical entry for list operations using cached metadata
// from the .versions directory entry. This achieves SINGLE-SCAN efficiency - no additional getEntry calls needed.
//
// For N versioned objects:
// - Before: N×1 to N×12 find operations per list
// - After: 0 extra find operations (all metadata cached in .versions directory)
//
// Without useCached it reads the version file even when the cached metadata is
// complete, since that keeps no type or user metadata.
//
// Returns ErrDeleteMarker if the latest version is a delete marker (expected condition, not an error).
func (s3a *S3ApiServer) getLatestVersionEntryFromDirectoryEntry(bucket, object string, versionsDirEntry *filer_pb.Entry, useCached bool) (*filer_pb.Entry, error) {
	// Defensive nil check
	if versionsDirEntry == nil {
		return nil, fmt.Errorf("nil .versions directory entry")
	}

	normalizedObject := s3_constants.NormalizeObjectKey(object)

	// The latest-version pointer is normally cached on the .versions directory
	// entry, giving a single-scan listing. In a multi-filer deployment the pointer
	// is written on the key's owner filer and may be absent on the filer serving
	// this list, so recover by rescanning .versions/ rather than dropping the
	// object from the listing entirely (the version files themselves replicate
	// here). Indexing a nil Extended map is safe and yields !ok.
	latestVersionIdBytes, hasLatestVersionId := versionsDirEntry.Extended[s3_constants.ExtLatestVersionIdKey]
	if !hasLatestVersionId {
		return s3a.recoverLatestListEntryByScan(bucket, normalizedObject, nullVersionIsLatest(versionsDirEntry))
	}

	// Check if this is a delete marker (should not be shown in regular list)
	if deleteMarkerIsLatest(versionsDirEntry) {
		return nil, ErrDeleteMarker
	}

	latestVersionId := string(latestVersionIdBytes)
	another := s3a.latestPointerVersionId(versionsDirEntry) == ""
	if !another && s3lifecycle.VersionIDOfFile(string(versionsDirEntry.Extended[s3_constants.ExtLatestVersionFileNameKey]), nil) == "" {
		// Only a name without a generated id has its file read: a listing asks for many keys.
		// Without an answer the cached metadata stands.
		another, _ = pointsToAnotherKey(s3a.getEntry, s3a.bucketDir(bucket)+"/"+normalizedObject+s3_constants.VersionsFolder, versionsDirEntry)
	}
	if another {
		return s3a.recoverLatestListEntryByScan(bucket, normalizedObject, nullVersionIsLatest(versionsDirEntry))
	}

	// Try to use cached metadata for zero-copy list (single-scan efficiency)
	sizeBytes, hasSize := versionsDirEntry.Extended[s3_constants.ExtLatestVersionSizeKey]
	mtimeBytes, hasMtime := versionsDirEntry.Extended[s3_constants.ExtLatestVersionMtimeKey]
	etagBytes, hasEtag := versionsDirEntry.Extended[s3_constants.ExtLatestVersionETagKey]

	if useCached && hasSize && hasMtime && hasEtag {
		size, sizeErr := strconv.ParseUint(string(sizeBytes), 10, 64)
		mtime, mtimeErr := strconv.ParseInt(string(mtimeBytes), 10, 64)
		if sizeErr == nil && mtimeErr == nil {
			// Use cached metadata - no getEntry call needed!
			glog.V(3).Infof("getLatestVersionEntryFromDirectoryEntry: using cached metadata for %s/%s (size=%d, mtime=%d)", bucket, normalizedObject, size, mtime)

			logicalEntry := &filer_pb.Entry{
				Name:        path.Base(normalizedObject),
				IsDirectory: false,
				Attributes: &filer_pb.FuseAttributes{
					FileSize: size,
					Mtime:    mtime,
				},
				Extended: map[string][]byte{
					s3_constants.ExtVersionIdKey: []byte(latestVersionId),
					s3_constants.ExtETagKey:      etagBytes,
				},
			}

			// Attempt to parse the ETag and set it as Md5 attribute for compatibility with filer.ETag().
			// This is a partial fix for single-part uploads. Multipart ETags will still use ExtETagKey.
			if len(etagBytes) >= 2 && etagBytes[0] == '"' && etagBytes[len(etagBytes)-1] == '"' {
				unquotedEtag := etagBytes[1 : len(etagBytes)-1]
				if !bytes.Contains(unquotedEtag, []byte("-")) {
					if md5bytes, err := hex.DecodeString(string(unquotedEtag)); err == nil {
						logicalEntry.Attributes.Md5 = md5bytes
					}
				}
			}

			// Add owner if cached
			if ownerBytes, hasOwner := versionsDirEntry.Extended[s3_constants.ExtLatestVersionOwnerKey]; hasOwner {
				logicalEntry.Extended[s3_constants.ExtAmzOwnerKey] = ownerBytes
			}

			// Add storage class if cached. Without it the listing falls back to
			// the default and reports a different class than HEAD does for the
			// same object.
			if storageClassBytes, hasStorageClass := versionsDirEntry.Extended[s3_constants.ExtLatestVersionStorageClassKey]; hasStorageClass {
				logicalEntry.Extended[s3_constants.AmzStorageClass] = storageClassBytes
			}

			return logicalEntry, nil
		}
		glog.Warningf("getLatestVersionEntryFromDirectoryEntry: failed to parse cached metadata for %s/%s, falling back. sizeErr:%v, mtimeErr:%v", bucket, normalizedObject, sizeErr, mtimeErr)
	}

	// Fallback: fetch version file if cached metadata not available (for older versions)
	latestVersionFile := s3_constants.LatestVersionFileName(versionsDirEntry.Extended)
	if latestVersionFile == "" {
		return s3a.recoverLatestListEntryByScan(bucket, normalizedObject, nullVersionIsLatest(versionsDirEntry))
	}

	glog.V(3).Infof("getLatestVersionEntryFromDirectoryEntry: fetching version file for %s/%s (no cached metadata)", bucket, normalizedObject)

	bucketDir := s3a.bucketDir(bucket)
	versionsObjectPath := normalizedObject + s3_constants.VersionsFolder
	latestVersionPath := path.Join(versionsObjectPath, latestVersionFile)
	latestVersionEntry, err := s3a.getEntry(bucketDir, latestVersionPath)
	if err != nil {
		// The pointer names a version file that is gone: find the current
		// version by rescanning .versions/, as GET does for a stale pointer.
		if errors.Is(err, filer_pb.ErrNotFound) || status.Code(err) == codes.NotFound {
			return s3a.recoverLatestListEntryByScan(bucket, normalizedObject, nullVersionIsLatest(versionsDirEntry))
		}
		return nil, fmt.Errorf("failed to get latest version file %s: %w", latestVersionPath, err)
	}
	if versionIdFromEntry(latestVersionEntry) == "" {
		return s3a.recoverLatestListEntryByScan(bucket, normalizedObject, nullVersionIsLatest(versionsDirEntry))
	}

	// Check if this is a delete marker (should not be shown in regular list)
	if latestVersionEntry.Extended != nil {
		if deleteMarker, exists := latestVersionEntry.Extended[s3_constants.ExtDeleteMarkerKey]; exists && string(deleteMarker) == "true" {
			return nil, ErrDeleteMarker
		}
	}

	// Create a logical entry that appears at the object path (not the versioned path)
	logicalEntry := &filer_pb.Entry{
		Name:        path.Base(normalizedObject),
		IsDirectory: false,
		Attributes:  latestVersionEntry.Attributes,
		Extended:    latestVersionEntry.Extended,
		Chunks:      latestVersionEntry.Chunks,
		Content:     latestVersionEntry.Content,
	}

	return logicalEntry, nil
}

// nullObjectWins decides, with no latest-version pointer and no null-is-latest
// signal to consult, whether the base-path null object or the newest scanned
// version is the current version: the newer mtime wins, and a tie goes to the
// version, since second-resolution mtimes cannot order same-second writes and
// an intentional null carries the ExtNullVersionIsLatestKey signal. The
// NoncurrentSinceNs demotion stamp is deliberately not consulted: promotions
// do not clear it, so it does not prove the null displaced the version. A null
// delete marker next to the null object is one the object's write replaced.
func nullObjectWins(regular, latest *filer_pb.Entry) bool {
	if latest == nil || versionIdFromEntry(latest) == "null" {
		return true
	}
	return regular.GetAttributes().GetMtime() > latest.GetAttributes().GetMtime()
}

// NullObjectWins exposes nullObjectWins to callers outside this package that resolve
// the current version without a pointer.
func NullObjectWins(regular, latest *filer_pb.Entry) bool {
	return nullObjectWins(regular, latest)
}

// nullVersionIsLatest reports the explicit signal a suspended-versioning write
// leaves on the .versions directory when the null object is current.
func nullVersionIsLatest(versionsDirEntry *filer_pb.Entry) bool {
	return versionsDirEntry != nil && string(versionsDirEntry.Extended[s3_constants.ExtNullVersionIsLatestKey]) == "true"
}

// recoverLatestListEntryByScan rebuilds an object's current-version list entry by
// rescanning .versions/ when the cached latest-version pointer is missing on the
// filer serving the list. This is the listing-path counterpart to the read path's
// recoverLatestVersionWithoutPointer, and the cure for a multi-filer undercount:
// the pointer is written on the key's owner filer and may not be present on the
// serving filer, but the version files themselves replicate, so a local rescan
// resolves the current version. It is read-only on purpose — a single list can
// touch many objects, so it does not persist a pointer (which would amplify into
// a write per diverged object); convergence is handled on the write/replication
// side. Returns ErrDeleteMarker when the current version is a delete marker
// (excluded from a regular listing) and filer_pb.ErrNotFound when nothing remains.
func (s3a *S3ApiServer) recoverLatestListEntryByScan(bucket, normalizedObject string, nullIsLatest bool) (*filer_pb.Entry, error) {
	bucketDir := s3a.bucketDir(bucket)
	versionsDir := bucketDir + "/" + normalizedObject + s3_constants.VersionsFolder

	// An absent pointer can mean a suspended-versioning write made the null
	// object current (the write clears the pointer and leaves the explicit
	// nullIsLatest signal), or that the pointer has not replicated to this
	// filer while the version files have.
	regularEntry, regularErr := s3a.getObjectEntryRoutedByKey(bucket, normalizedObject)
	if regularErr != nil && !isFilerNotFound(regularErr) {
		return nil, fmt.Errorf("read %s/%s: %w", bucket, normalizedObject, regularErr)
	}
	hasNull := regularErr == nil && isNullVersionObject(regularEntry, normalizedObject) &&
		!s3a.isStoredVersion(normalizedObject, regularEntry.Extended)
	if hasNull && nullIsLatest {
		return regularEntry, nil
	}
	if nullIsLatest {
		// The null version went since the entry was listed, mostly for its delete marker.
		versionsEntry, err := s3a.getObjectScopedEntryRoutedByKey(bucket, normalizedObject, bucketDir, normalizedObject+s3_constants.VersionsFolder)
		if err != nil && !isObjectEntryMiss(err) {
			return nil, fmt.Errorf("read %s/%s%s: %w", bucket, normalizedObject, s3_constants.VersionsFolder, err)
		}
		if err == nil && string(versionsEntry.Extended[s3_constants.ExtLatestVersionIsDeleteMarker]) == "true" {
			return nil, ErrDeleteMarker
		}
	}

	latestEntry, latestVersionId, _, isDeleteMarker, err := scanLatestVersionEntry(s3a.objectScopedLister(bucket, normalizedObject), versionsDir)
	if err != nil {
		return nil, err
	}
	if hasNull && nullObjectWins(regularEntry, latestEntry) {
		return regularEntry, nil
	}
	if latestEntry == nil {
		return nil, fmt.Errorf("%w: no current version for %s/%s", filer_pb.ErrNotFound, bucket, normalizedObject)
	}
	if isDeleteMarker {
		return nil, ErrDeleteMarker
	}

	// Present the version file as a logical entry at the object's base path,
	// matching the cached fast path's output shape. Copy Extended rather than
	// share the scanned entry's map, since we stamp the version id onto it.
	extended := make(map[string][]byte, len(latestEntry.Extended)+1)
	for k, v := range latestEntry.Extended {
		extended[k] = v
	}
	extended[s3_constants.ExtVersionIdKey] = []byte(latestVersionId)
	return &filer_pb.Entry{
		Name:        path.Base(normalizedObject),
		IsDirectory: false,
		Attributes:  latestEntry.Attributes,
		Extended:    extended,
		Chunks:      latestEntry.Chunks,
		Content:     latestEntry.Content,
	}, nil
}

// getObjectOwnerFromVersion extracts object owner information from version metadata
// getObjectOwnerFromVersion resolves the owner recorded on a listed version.
// OwnerID was extracted from the version entry's Extended metadata during
// listing; an empty value means that entry carries no owner (data written
// before owners were stamped), so re-fetching the same entry cannot answer
// differently and would only add one filer round-trip per listed version.
func (s3a *S3ApiServer) getObjectOwnerFromVersion(version *ObjectVersion) CanonicalUser {
	if version.OwnerID != "" {
		ownerDisplayName := s3a.iam.GetAccountNameById(version.OwnerID)
		return CanonicalUser{ID: version.OwnerID, DisplayName: ownerDisplayName}
	}
	return CanonicalUser{ID: s3_constants.AccountAnonymousId, DisplayName: "anonymous"}
}

func entryExtended(v *ObjectVersion) map[string][]byte {
	return map[string][]byte{
		s3_constants.AmzStorageClass: []byte(v.StorageClass),
		s3_constants.ExtAmzOwnerKey:  []byte(v.OwnerID),
		s3_constants.ExtETagKey:      []byte(v.ETag),
	}
}

// getObjectOwnerFromEntry extracts object owner information from a file entry
func (s3a *S3ApiServer) getObjectOwnerFromEntry(entry *filer_pb.Entry) CanonicalUser {
	if entry != nil && entry.Extended != nil {
		if ownerBytes, exists := entry.Extended[s3_constants.ExtAmzOwnerKey]; exists {
			ownerId := string(ownerBytes)
			ownerDisplayName := s3a.iam.GetAccountNameById(ownerId)
			return CanonicalUser{ID: ownerId, DisplayName: ownerDisplayName}
		}
	}

	// Fallback: return anonymous if no owner found
	return CanonicalUser{ID: s3_constants.AccountAnonymousId, DisplayName: "anonymous"}
}
