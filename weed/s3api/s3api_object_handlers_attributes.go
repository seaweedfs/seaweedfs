package s3api

import (
	"encoding/json"
	"encoding/xml"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

const maxPartsListDefault = 1000

// GetObjectAttributesResponse is the XML response for GetObjectAttributes.
type GetObjectAttributesResponse struct {
	XMLName      xml.Name                  `xml:"GetObjectAttributesResponse"`
	ETag         string                    `xml:"ETag,omitempty"`
	Checksum     *ObjectAttributesChecksum `xml:"Checksum,omitempty"`
	ObjectParts  *ObjectAttributesParts    `xml:"ObjectParts,omitempty"`
	StorageClass string                    `xml:"StorageClass,omitempty"`
	ObjectSize   *int64                    `xml:"ObjectSize,omitempty"`
}

// ObjectAttributesChecksum holds checksum info for GetObjectAttributes.
type ObjectAttributesChecksum struct {
	ChecksumResult
	ChecksumType string `xml:"ChecksumType,omitempty"`
}

// ObjectAttributesParts holds parts info for GetObjectAttributes.
type ObjectAttributesParts struct {
	IsTruncated          bool                    `xml:"IsTruncated"`
	MaxParts             int                     `xml:"MaxParts"`
	NextPartNumberMarker int                     `xml:"NextPartNumberMarker"`
	PartNumberMarker     int                     `xml:"PartNumberMarker"`
	TotalPartsCount      int                     `xml:"PartsCount"`
	Parts                []*ObjectAttributesPart `xml:"Part"`
}

// ObjectAttributesPart holds info for a single part.
type ObjectAttributesPart struct {
	PartNumber int   `xml:"PartNumber"`
	Size       int64 `xml:"Size"`
	ChecksumResult
}

// parseObjectAttributes parses the X-Amz-Object-Attributes header.
func parseObjectAttributes(h http.Header) map[string]struct{} {
	attrs := make(map[string]struct{})
	for _, headerVal := range h.Values(s3_constants.AmzObjectAttributes) {
		for _, v := range strings.Split(strings.TrimSpace(headerVal), ",") {
			v = strings.TrimSpace(v)
			if v != "" {
				attrs[v] = struct{}{}
			}
		}
	}
	return attrs
}

// validateObjectAttributes checks that all requested attributes are valid.
func validateObjectAttributes(attrs map[string]struct{}) bool {
	for attr := range attrs {
		switch attr {
		case "ETag", "Checksum", "StorageClass", "ObjectSize", "ObjectParts":
		default:
			return false
		}
	}
	return true
}

// objectAttributesChecksum returns the additional checksum that PutObject or
// CompleteMultipartUpload stored with the object, or nil if it has none.
func objectAttributesChecksum(entry *filer_pb.Entry) *ObjectAttributesChecksum {
	if entry == nil || entry.Extended == nil {
		return nil
	}
	value := string(entry.Extended[s3_constants.ExtChecksumValue])
	if value == "" {
		return nil
	}
	checksum := &ObjectAttributesChecksum{ChecksumType: string(entry.Extended[s3_constants.ExtChecksumType])}
	checksum.SetChecksum(string(entry.Extended[s3_constants.ExtChecksumAlgorithm]), value)
	if checksum.ChecksumResult == (ChecksumResult{}) {
		return nil
	}
	return checksum
}

func (s3a *S3ApiServer) GetObjectAttributesHandler(w http.ResponseWriter, r *http.Request) {
	bucket, object := s3_constants.GetBucketAndObject(r)
	glog.V(3).Infof("GetObjectAttributesHandler %s %s", bucket, object)

	// Parse and validate requested attributes
	requestedAttrs := parseObjectAttributes(r.Header)
	if len(requestedAttrs) == 0 || !validateObjectAttributes(requestedAttrs) {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidAttributeName)
		return
	}

	// Parse optional pagination headers for ObjectParts
	maxParts := maxPartsListDefault
	if v := r.Header.Get(s3_constants.AmzMaxParts); v != "" {
		parsed, err := strconv.Atoi(v)
		if err != nil || parsed < 0 {
			s3err.WriteErrorResponse(w, r, s3err.ErrInvalidMaxParts)
			return
		}
		maxParts = parsed
		if maxParts > maxPartsListDefault {
			maxParts = maxPartsListDefault
		}
	}
	partNumberMarker := 0
	if v := r.Header.Get(s3_constants.AmzPartNumberMarker); v != "" {
		parsed, err := strconv.Atoi(v)
		if err != nil || parsed < 0 {
			s3err.WriteErrorResponse(w, r, s3err.ErrInvalidPartNumberMarker)
			return
		}
		partNumberMarker = parsed
	}

	// Check for specific version ID
	versionId := r.URL.Query().Get("versionId")
	if errCode := s3a.checkVersionIdConfigured(bucket, versionId); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	var (
		entry *filer_pb.Entry
		err   error
	)

	versioningConfigured, err := s3a.isVersioningConfigured(bucket)
	if err != nil {
		if err == filer_pb.ErrNotFound {
			s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchBucket)
			return
		}
		glog.Errorf("Error checking versioning for bucket %s: %v", bucket, err)
		s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		return
	}

	if versioningConfigured {
		var targetVersionId string

		if versionId != "" {
			entry, err = s3a.getSpecificObjectVersion(bucket, object, versionId)
			if err != nil {
				s3err.WriteErrorResponse(w, r, s3a.versionMissCode(bucket, object, versionId, err))
				return
			}
			targetVersionId = versionId
		} else {
			bucketDir := s3a.bucketDir(bucket)
			normalizedObject := s3_constants.NormalizeObjectKey(object)
			versionsDir := normalizedObject + s3_constants.VersionsFolder

			versionsEntry, versionsErr := s3a.getObjectScopedEntryRoutedByKey(bucket, normalizedObject, bucketDir, versionsDir)
			if versionsErr == nil && versionsEntry != nil {
				entry, err = s3a.getLatestObjectVersion(bucket, object)
				if err != nil {
					s3err.WriteErrorResponse(w, r, classifyCopySourceError(nil, err))
					return
				}
			} else if errors.Is(versionsErr, filer_pb.ErrNotFound) {
				// The null version, kept at the key's own path, as GET resolves it: a
				// "dir/" key needs its marker there, a key without the slash an object.
				regularEntry, regularErr := s3a.getObjectEntryRoutedByKey(bucket, normalizedObject)
				if regularErr == nil && isNullVersionObject(regularEntry, normalizedObject) {
					entry = regularEntry
					targetVersionId = "null"
				} else {
					s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchKey)
					return
				}
			} else {
				entry, err = s3a.getLatestObjectVersion(bucket, object)
				if err != nil {
					s3err.WriteErrorResponse(w, r, classifyCopySourceError(nil, err))
					return
				}
			}

			if targetVersionId == "" {
				if entry.Extended != nil {
					if versionIdBytes, exists := entry.Extended[s3_constants.ExtVersionIdKey]; exists {
						targetVersionId = string(versionIdBytes)
					}
				}
				if targetVersionId == "" {
					targetVersionId = "null"
				}
			}
		}

		// Check for delete marker
		if entry.Extended != nil {
			if deleteMarker, exists := entry.Extended[s3_constants.ExtDeleteMarkerKey]; exists && string(deleteMarker) == "true" {
				w.Header().Set(s3_constants.AmzDeleteMarker, "true")
				s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchKey)
				return
			}
		}

		w.Header().Set("x-amz-version-id", targetVersionId)
	} else {
		entry, err = s3a.fetchObjectEntry(bucket, object)
		if err != nil {
			s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
			return
		}
		if entry != nil {
			if err := checkKeyEntry(entry, object); errors.Is(err, errDirectoryKeyHoldsObject) {
				// "dir/" is the directory the object "dir" has other keys
				// under, and answers as its HEAD does, not with that object.
				entry = bareDirectoryView(entry)
			} else if err != nil {
				entry = nil
			}
		}
		if entry == nil {
			s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchKey)
			return
		}
	}

	action := s3_constants.S3_ACTION_GET_OBJECT_ATTRIBUTES
	if versionId != "" {
		action = s3_constants.S3_ACTION_GET_OBJECT_VERSION_ATTRIBUTES
	}
	if errCode := s3a.recheckPolicyWithObjectEntry(r, bucket, object, action, entry.Extended, "GetObjectAttributesHandler"); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	// AWS also asks for the version read grant on a versioned attributes
	// request: s3:GetObjectVersionAttributes alone is not sufficient.
	if versionId != "" {
		if errCode := s3a.checkVersionReadGrant(r, bucket, object, versionId, entry.Extended); errCode != s3err.ErrNone {
			s3err.WriteErrorResponse(w, r, errCode)
			return
		}
	}

	// Evaluate conditional headers against the resolved entry (after version resolution)
	// This ensures conditions are checked against the correct version, not always the latest
	if s3a.hasConditionalHeaders(r) {
		headers := parseConditionalHeadersForReads(r)
		result := s3a.validateConditionalHeadersForReads(r, headers, entry, bucket, object)
		if result.ErrorCode != s3err.ErrNone {
			glog.V(3).Infof("GetObjectAttributesHandler: Conditional header check failed for %s/%s with error %v", bucket, object, result.ErrorCode)
			if result.ErrorCode == s3err.ErrNotModified && result.ETag != "" {
				w.Header().Set("ETag", result.ETag)
			}
			s3err.WriteErrorResponse(w, r, result.ErrorCode)
			return
		}
	}

	if entry == nil {
		s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		return
	}

	if errCode := s3a.checkDirectorySSEAccess(r, entry, s3a.detectPrimarySSEType(entry)); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	// Build response with only requested attributes
	resp := &GetObjectAttributesResponse{}

	if _, ok := requestedAttrs["ETag"]; ok {
		etag := s3a.getObjectETag(entry)
		resp.ETag = strings.Trim(etag, `"`)
	}

	if _, ok := requestedAttrs["StorageClass"]; ok {
		storageClass := "STANDARD"
		if entry.Extended != nil {
			if sc, exists := entry.Extended[s3_constants.AmzStorageClass]; exists && len(sc) > 0 {
				storageClass = string(sc)
			}
		}
		resp.StorageClass = storageClass
	}

	if _, ok := requestedAttrs["Checksum"]; ok {
		resp.Checksum = objectAttributesChecksum(entry)
	}

	if _, ok := requestedAttrs["ObjectSize"]; ok {
		var size int64
		if entry.Attributes != nil {
			size = int64(entry.Attributes.FileSize)
		}
		resp.ObjectSize = &size
	}

	if _, ok := requestedAttrs["ObjectParts"]; ok {
		resp.ObjectParts = s3a.buildObjectAttributesParts(entry, maxParts, partNumberMarker)
	}

	// Set Last-Modified, remove Content-Type
	if entry.Attributes != nil && entry.Attributes.Mtime > 0 {
		w.Header().Set("Last-Modified", time.Unix(entry.Attributes.Mtime, 0).UTC().Format(http.TimeFormat))
	}
	w.Header().Del("Content-Type")

	writeSuccessResponseXML(w, r, resp)
}

// buildObjectAttributesParts builds the ObjectParts section from multipart metadata.
func (s3a *S3ApiServer) buildObjectAttributesParts(entry *filer_pb.Entry, maxParts, partNumberMarker int) *ObjectAttributesParts {
	if entry.Extended == nil {
		return nil
	}

	boundariesJSON, exists := entry.Extended[s3_constants.SeaweedFSMultipartPartBoundaries]
	if !exists {
		return nil
	}

	var boundaries []PartBoundaryInfo
	if err := json.Unmarshal(boundariesJSON, &boundaries); err != nil {
		glog.Warningf("GetObjectAttributes: failed to unmarshal part boundaries: %v", err)
		return nil
	}

	if len(boundaries) == 0 {
		return nil
	}

	parts := &ObjectAttributesParts{
		PartNumberMarker: partNumberMarker,
		MaxParts:         maxParts,
		TotalPartsCount:  len(boundaries),
	}

	chunks := entry.GetChunks()
	for _, b := range boundaries {
		if b.PartNumber <= partNumberMarker {
			continue
		}
		if len(parts.Parts) >= maxParts {
			parts.IsTruncated = true
			break
		}

		var partSize int64
		if b.EndOffset > b.StartOffset {
			partSize = b.EndOffset - b.StartOffset
		} else if b.StartChunk >= 0 && b.EndChunk >= 0 && b.StartChunk < len(chunks) && b.EndChunk <= len(chunks) && b.StartChunk < b.EndChunk {
			for ci := b.StartChunk; ci < b.EndChunk; ci++ {
				partSize += int64(chunks[ci].Size)
			}
		}

		parts.NextPartNumberMarker = b.PartNumber
		part := &ObjectAttributesPart{
			PartNumber: b.PartNumber,
			Size:       partSize,
		}
		part.SetChecksum(string(entry.Extended[s3_constants.ExtChecksumAlgorithm]), b.Checksum)
		parts.Parts = append(parts.Parts, part)
	}

	return parts
}
