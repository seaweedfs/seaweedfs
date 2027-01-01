package s3api

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"cmp"
	"crypto/md5"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"mime"
	"net/http"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3notification"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"golang.org/x/net/http/httpguts"
)

func isExtractZip(r *http.Request) bool {
	return namesZipExtract(r) || isSnowball(r)
}

// namesZipExtract: ?extract=zip or X-Seaweedfs-Extract. An upload is answered
// with the report of the members, a read or a listing from inside a stored zip.
func namesZipExtract(r *http.Request) bool {
	return r.URL.Query().Get("extract") == "zip" ||
		r.Header.Get(s3_constants.SeaweedFSExtract) == "zip"
}

// isSnowball: AWS Snowball auto-extract, header presence requests extraction.
func isSnowball(r *http.Request) bool {
	v := r.Header.Get(s3_constants.AmzMetaSnowballAutoExtract)
	return v != "" && v != "false"
}

func hasExplicitSseHeaders(r *http.Request) bool {
	return r.Header.Get(s3_constants.AmzServerSideEncryption) != "" ||
		r.Header.Get(s3_constants.AmzServerSideEncryptionAwsKmsKeyId) != "" ||
		r.Header.Get(s3_constants.AmzServerSideEncryptionCustomerAlgorithm) != ""
}

type extractMemberResult struct {
	Name string `json:"name"`
	Size int64  `json:"size,omitempty"`
	ETag string `json:"etag,omitempty"`
}

type extractZipResult struct {
	Extracted []*extractMemberResult `json:"extracted"`
	Errors    []string               `json:"errors,omitempty"`
}

// tarMemberHeader adds to the request's headers the user metadata and content
// headers a member carries in its PAX records.
func tarMemberHeader(request http.Header, records map[string]string) http.Header {
	header := request.Clone()
	header.Del("Content-Type") // the archive's
	for record, value := range records {
		name, found := strings.CutPrefix(record, "minio.metadata.")
		if !found || !httpguts.ValidHeaderFieldName(name) || !httpguts.ValidHeaderFieldValue(value) {
			continue
		}
		switch name = http.CanonicalHeaderKey(name); name {
		case "Cache-Control", "Content-Disposition", "Content-Encoding", "Content-Language", "Content-Type", "Expires":
		default:
			if !strings.HasPrefix(name, s3_constants.AmzUserMetaPrefix) {
				continue
			}
		}
		header.Set(name, value)
	}
	return header
}

// extractZipObject writes a PutObject archive body as one object per member
// under the object's directory, like AWS Snowball's
// x-amz-meta-snowball-auto-extract, which also takes a tar. The archive object
// itself is not stored.
func (s3a *S3ApiServer) extractZipObject(w http.ResponseWriter, r *http.Request, bucket, object string, dataReader io.Reader) {
	if hasExplicitSseHeaders(r) {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRequest)
		return
	}
	tagSet, tagCode := validatePutHeaders(r)
	if tagCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, tagCode)
		return
	}

	versioningState, err := s3a.getVersioningState(bucket)
	if err != nil {
		if errors.Is(err, filer_pb.ErrNotFound) {
			if !s3a.handleAutoCreateBucket(w, r, bucket, "PutObjectHandler") {
				return
			}
			versioningState, err = s3a.getVersioningState(bucket)
		}
		if err != nil {
			glog.Errorf("extractZipObject: versioning state for bucket %s: %v", bucket, err)
			s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
			return
		}
	}
	versioningConfigured := versioningState != ""

	r, aclCode := s3a.preparePutObjectACL(r, bucket)
	if aclCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, aclCode)
		return
	}

	objectLockEnabled, lockErr := s3a.isObjectLockEnabled(bucket)
	if lockErr != nil && !errors.Is(lockErr, filer_pb.ErrNotFound) {
		glog.Errorf("extractZipObject: object lock state for bucket %s: %v", bucket, lockErr)
		s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		return
	}
	// Malformed or unauthorized lock headers fail the request outright, the
	// same as a standalone PutObject; per-member permission re-checks happen in
	// authorizeMember.
	if vErr := s3a.validateObjectLockHeaders(r, bucket, object, objectLockEnabled); vErr != nil {
		s3err.WriteErrorResponse(w, r, mapValidationErrorToS3Error(vErr))
		return
	}

	// Checksums describing the archive body are verified while it spools, then
	// scrubbed so members are validated against their own bytes instead.
	requestQuery := parseRequestQuery(r)
	archiveMd5 := r.Header.Get("Content-Md5")
	var archiveMd5Hash hash.Hash
	if archiveMd5 != "" && !fips140Enforced() {
		archiveMd5Hash = md5.New()
		dataReader = io.TeeReader(dataReader, archiveMd5Hash)
	}
	snowball := isSnowball(r)
	archiveETag := util.NewMd5()
	if snowball {
		dataReader = io.TeeReader(dataReader, archiveETag)
	}
	archiveChecksumAlgo, archiveChecksumHeader, checksumCode := detectRequestedChecksumAlgorithmQ(r, requestQuery)
	if checksumCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, checksumCode)
		return
	}
	var archiveChecksumHash hash.Hash
	expectedArchiveChecksum := ""
	if archiveChecksumAlgo != ChecksumAlgorithmNone {
		if archiveChecksumHash = getCheckSumWriter(archiveChecksumAlgo); archiveChecksumHash != nil {
			dataReader = io.TeeReader(dataReader, archiveChecksumHash)
		}
		expectedArchiveChecksum = lookupHeaderOrQuery(r, requestQuery, archiveChecksumHeader)
	}
	scrubArchiveChecksums(r)
	// Content-Encoding describes the archive body on the wire; the members it
	// fans out to are stored as-is.
	r.Header.Del("Content-Encoding")

	ra, size, cleanup, err := filer.SpoolZipReader(dataReader, 0)
	if err != nil {
		if errors.Is(err, filer.ErrZipTooLarge) {
			s3err.WriteErrorResponse(w, r, s3err.ErrEntityTooLarge)
		} else if errors.Is(err, io.ErrUnexpectedEOF) && r.Context().Err() == nil {
			s3err.WriteErrorResponse(w, r, s3err.ErrIncompleteBody)
		} else {
			s3err.WriteErrorResponse(w, r, mapChunkedUploadErrorToS3Error(r.Context(), err))
		}
		return
	}
	defer cleanup()
	r = r.WithContext(filer.WithZipMemberCharge(r.Context(), size))
	if errCode := verifyArchiveChecksums(archiveMd5, archiveMd5Hash, expectedArchiveChecksum, archiveChecksumHash); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}
	isTar := snowball && filer.IsTarArchive(r.Context(), ra, size)
	var zr *zip.Reader
	var tarStream io.Reader
	if isTar {
		var check io.Reader
		if check, err = filer.OpenTarArchive(r.Context(), ra, size); err == nil {
			err = filer.CheckTarLimits(r.Context(), check)
		}
		if err == nil {
			tarStream, err = filer.OpenTarArchive(r.Context(), ra, size)
		}
	} else if zr, err = zip.NewReader(ra, size); err == nil {
		err = filer.CheckZipLimits(zr)
	}
	if err != nil {
		glog.V(1).Infof("extractZipObject: archive for %s/%s: %v", bucket, object, err)
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRequest)
		return
	}

	prefix, ignoreDirs, ignoreErrors := "", false, false
	if snowball {
		ignoreDirs = strings.EqualFold(r.Header.Get(s3_constants.AmzMetaSnowballIgnoreDirs), "true")
		ignoreErrors = strings.EqualFold(r.Header.Get(s3_constants.AmzMetaSnowballIgnoreErrors), "true")
		if given := strings.Trim(r.Header.Get(s3_constants.AmzMetaSnowballPrefix), "/"); given != "" {
			// Policies have to see the key that is written.
			var ok bool
			if prefix, ok = filer.SanitizeMemberName(given); !ok {
				s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRequest)
				return
			}
		}
		// The options are not metadata of the members.
		for _, key := range []string{s3_constants.AmzMetaSnowballAutoExtract, s3_constants.AmzMetaSnowballPrefix,
			s3_constants.AmzMetaSnowballIgnoreDirs, s3_constants.AmzMetaSnowballIgnoreErrors} {
			r.Header.Del(key)
		}
	}

	root := object
	if !strings.HasSuffix(root, "/") {
		root = path.Dir(root)
	}
	root = strings.TrimSuffix(root, "/")
	if root == "." {
		root = ""
	}

	identity, _ := s3_constants.GetIdentityFromContext(r).(*Identity)
	result := &extractZipResult{}

	join := func(rel string) string {
		if root == "" {
			return rel
		}
		return root + "/" + rel
	}
	// authorizeMember applies to a member key the same checks a standalone
	// PutObject of that key would face: IAM, its ACL, table layout, bucket policy,
	// object-lock header permissions, and existing-entry protections.
	authorizeMember := func(r *http.Request, identity *Identity, memberKey string) s3err.ErrorCode {
		if !s3_constants.IsValidObjectKey(memberKey) {
			return s3err.ErrInvalidRequest
		}
		// The policies see the ACL as it counts, also one that is in the signed query.
		policyReq, code := putObjectACLPolicyRequest(r, s3_constants.ACTION_WRITE, bucket, memberKey)
		if code != s3err.ErrNone {
			return code
		}
		if code := s3a.iam.AuthorizeObjectWrite(policyReq, identity, bucket, memberKey); code != s3err.ErrNone {
			return code
		}
		if requestsAcl(policyReq) {
			if code := s3a.iam.AuthorizeObjectAclWrite(policyReq, identity, bucket, memberKey); code != s3err.ErrNone {
				return code
			}
			if code := s3a.checkPutObjectACLPolicy(policyReq, bucket, memberKey); code != s3err.ErrNone {
				return code
			}
		}
		if err := s3a.validateTableBucketObjectPath(bucket, memberKey); err != nil {
			return s3err.ErrAccessDenied
		}
		if code := s3a.checkVersionFileWrite(bucket, memberKey, "extractZipObject"); code != s3err.ErrNone {
			return code
		}
		if code, _ := s3a.checkPolicyWithEntry(r, bucket, memberKey, string(s3_constants.ACTION_WRITE), "", nil); code != s3err.ErrNone {
			return code
		}
		if code := s3a.recheckTagConditionedPolicyWithLookup(r, bucket, memberKey, "", string(s3_constants.ACTION_WRITE), "extractZipObject"); code != s3err.ErrNone {
			return code
		}
		// Lock headers validated for the request still need the dedicated
		// permissions against the member's own key.
		if r.Header.Get(s3_constants.AmzObjectLockMode) != "" || r.Header.Get(s3_constants.AmzObjectLockRetainUntilDate) != "" {
			if !s3a.checkObjectLockHeaderPermission(r, bucket, memberKey, s3_constants.ACTION_PUT_OBJECT_RETENTION) {
				return s3err.ErrAccessDenied
			}
		}
		if r.Header.Get(s3_constants.AmzObjectLockLegalHold) != "" {
			if !s3a.checkObjectLockHeaderPermission(r, bucket, memberKey, s3_constants.ACTION_PUT_OBJECT_LEGAL_HOLD) {
				return s3err.ErrAccessDenied
			}
		}
		if !versioningConfigured {
			if lockErr := s3a.enforceObjectLockProtections(r, bucket, memberKey, "", s3a.evaluateGovernanceBypassRequest(r, bucket, memberKey)); lockErr != nil {
				return s3err.ErrAccessDenied
			}
		}
		return s3err.ErrNone
	}
	var failed s3err.ErrorCode
	var failedMember string
	fail := func(member string, code s3err.ErrorCode) {
		result.Errors = append(result.Errors, member+": "+s3err.GetAPIError(code).Code)
		failed, failedMember = code, member
	}
	// A member written is an object created. The events go out one DeleteObjects
	// worth at a time, so an archive does not overflow a target's queue, and
	// those of a failed request are sent too.
	var events []s3notification.Event
	publish := func() {
		s3a.publishObjectEvent(r, events...)
		events = nil
	}
	defer publish()
	created := func(event s3notification.Event) {
		event.Name, event.Bucket = s3notification.EventObjectCreatedPut, bucket
		// Without a filer stamp the gateway's clock orders a key's events. Read
		// it now: the batch may go out long after this member was written.
		event.LogTsNs = cmp.Or(event.LogTsNs, time.Now().UnixNano())
		if events = append(events, event); len(events) == deleteMultipleObjectsLimit {
			publish()
		}
	}
	writeMember := func(r *http.Request, rel string, memberReader io.Reader, memberSize int64) {
		memberKey := join(rel)
		r, identity, authCode := s3a.iam.refreshIdentity(r, identity)
		if authCode == s3err.ErrNone {
			authCode = authorizeMember(r, identity, memberKey)
		}
		if authCode != s3err.ErrNone {
			fail(memberKey, authCode)
			return
		}
		memberContentType := mime.TypeByExtension(path.Ext(memberKey))
		if memberContentType == "" {
			memberContentType = "application/octet-stream"
		}
		if isTar {
			// a tar member may name its own
			memberContentType = cmp.Or(r.Header.Get("Content-Type"), memberContentType)
		}
		// Write helpers read the object from route vars, e.g. for the SSE-KMS
		// encryption context ARN; point them at the member, not the archive.
		memberReq := mux.SetURLVars(r, map[string]string{
			"bucket": bucket,
			"object": memberKey,
		})
		memberReq.Header.Set("Content-Type", memberContentType)
		memberReq.ContentLength = memberSize
		memberReq, commit := withObjectCommit(memberReq)
		var etag, versionId string
		var errCode s3err.ErrorCode
		switch versioningState {
		case s3_constants.VersioningEnabled:
			versionId, etag, errCode, _ = s3a.putVersionedObject(memberReq, bucket, memberKey, memberReader, memberContentType)
		case s3_constants.VersioningSuspended:
			etag, errCode, _ = s3a.putSuspendedVersioningObject(memberReq, bucket, memberKey, memberReader, memberContentType)
		default:
			filePath := s3a.toFilerPath(bucket, memberKey)
			lifecycleTTLSec := s3a.lifecycleTTLForObjectWrite(bucket, memberKey, memberSize)
			etag, errCode, _ = s3a.putToFiler(memberReq, filePath, memberReader, bucket, memberKey, 1, lifecycleTTLSec, nil, false, "")
		}
		if errCode != s3err.ErrNone {
			fail(memberKey, errCode)
			return
		}
		result.Extracted = append(result.Extracted, &extractMemberResult{Name: memberKey, Size: memberSize, ETag: etag})
		logTsNs, size := commit.noted()
		created(s3notification.Event{Key: memberKey, ETag: etag, VersionID: versionId, Size: size, LogTsNs: logTsNs})
	}
	mkdirMember := func(memberKey string) {
		r, identity, authCode := s3a.iam.refreshIdentity(r, identity)
		if authCode == s3err.ErrNone {
			// Policies see a directory marker under its S3 key, which ends with a slash.
			authCode = authorizeMember(r, identity, memberKey+"/")
		}
		if authCode != s3err.ErrNone {
			fail(memberKey, authCode)
			return
		}
		storageClass, scCode := s3a.objectStorageClass(r.Header, bucket)
		if scCode != s3err.ErrNone {
			fail(memberKey, scCode)
			return
		}
		dirPath := s3a.toFilerPath(bucket, memberKey)
		dirName, entryName := path.Dir(dirPath), path.Base(dirPath)
		// The marker replaces the entry at the path, as in the explicit-directory
		// branch of PutObjectHandler.
		replace, code := s3a.newReplaceCheck(r, bucket, memberKey+"/", "")
		if code != s3err.ErrNone {
			fail(memberKey, code)
			return
		}
		markerCode := s3a.withObjectWriteLock(bucket, memberKey, nil, func() s3err.ErrorCode {
			return s3a.writeDirectoryMarker(r, replace, dirName, entryName, func(entry *filer_pb.Entry) {
				entry.Attributes.Mime = s3_constants.FolderMimeType
				if entry.Extended == nil {
					entry.Extended = make(map[string][]byte)
				}
				if storageClass != "" {
					entry.Extended[s3_constants.AmzStorageClass] = []byte(storageClass)
				}
				// Members are authorized with the archive's tags, so a directory keeps them as a file member does.
				for key, value := range tagSet {
					entry.Extended[S3TAG_PREFIX+key] = []byte(value)
				}
				s3a.setObjectOwnerFromRequest(r, bucket, entry)
				applyPutObjectACL(r, entry)
				if lockErr := s3a.extractObjectLockMetadataFromRequest(r, entry); lockErr != nil {
					glog.Errorf("extractZipObject: object lock metadata for %s/%s: %v", bucket, memberKey, lockErr)
				}
			})
		})
		if markerCode != s3err.ErrNone {
			fail(memberKey, markerCode)
			return
		}
		created(s3notification.Event{Key: memberKey + "/", ETag: fmt.Sprintf("%x", util.Md5(nil))})
	}

	// memberName applies the prefix option and the path rules to a member name.
	memberName := func(name string) (string, bool) {
		rel, ok := filer.SanitizeMemberName(name)
		if ok && prefix != "" {
			rel = prefix + "/" + rel
		}
		return rel, ok
	}

	if isTar {
		tr := tar.NewReader(tarStream)
		// Unless errors are ignored, a member that fails fails the request:
		// snowball clients read the status, not the report.
		for failed == s3err.ErrNone || ignoreErrors {
			header, nextErr := tr.Next()
			if r.Context().Err() != nil || nextErr != nil && nextErr != io.EOF {
				// no member's error, so not one to ignore
				s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
				return
			}
			if nextErr == io.EOF {
				break
			}
			// "tar -C dir ." names its members "./name".
			name := header.Name
			for strings.HasPrefix(name, "./") {
				name = name[2:]
			}
			if name == "" || name == "." {
				continue
			}
			switch header.Typeflag {
			case tar.TypeDir, tar.TypeReg, tar.TypeGNUSparse:
			default:
				result.Errors = append(result.Errors, header.Name+": unsupported member type")
				continue
			}
			rel, ok := memberName(name)
			if !ok {
				fail(header.Name, s3err.ErrInvalidRequest)
				continue
			}
			if header.Typeflag == tar.TypeDir {
				if !ignoreDirs {
					mkdirMember(join(rel))
				}
				continue
			}
			memberRequest := r.WithContext(r.Context())
			memberRequest.Header = tarMemberHeader(r.Header, header.PAXRecords)
			writeMember(memberRequest, rel, tr, header.Size)
		}
	} else {
		for _, zf := range zr.File {
			if ctxErr := r.Context().Err(); ctxErr != nil {
				result.Errors = append(result.Errors, ctxErr.Error())
				failed, failedMember = s3err.ErrInternalError, zf.Name
				break
			}
			rel, ok := filer.SanitizeZipMemberName(zf)
			if ok && prefix != "" {
				rel = prefix + "/" + rel
			}
			if !ok {
				result.Errors = append(result.Errors, zf.Name+": unsafe member name")
				failed, failedMember = s3err.ErrInvalidRequest, zf.Name
				continue
			}
			if zf.FileInfo().IsDir() {
				if !ignoreDirs {
					mkdirMember(join(rel))
				}
				continue
			}
			memberReader, openErr := zf.Open()
			if openErr != nil {
				result.Errors = append(result.Errors, rel+": "+openErr.Error())
				failed, failedMember = s3err.ErrInvalidRequest, rel
				continue
			}
			writeMember(r, rel, memberReader, int64(zf.UncompressedSize64))
			memberReader.Close()
		}
	}
	// A snowball client reads the status, not a report of the members, unless it
	// asked for the report by name. A tar has none.
	asPut := isTar || snowball && !namesZipExtract(r)
	if asPut && failed != s3err.ErrNone && !ignoreErrors {
		s3err.WriteErrorResponseWithMessage(w, r, failed, failedMember+": "+s3err.GetAPIError(failed).Description)
		return
	}

	publish()
	w.Header().Set(s3_constants.SeaweedFSExtractedCount, strconv.Itoa(len(result.Extracted)))
	if asPut {
		// Answered as the PutObject it is: S3 SDKs take a 200 whose body is
		// not XML for an error.
		setEtag(w, hex.EncodeToString(archiveETag.Sum(nil)))
		writeSuccessResponseEmpty(w, r)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(result)
}

// verifyArchiveChecksums compares the archive's supplied Content-Md5 and
// x-amz-checksum-* values against the bytes consumed while spooling. A nil
// hash means the client supplied nothing to check.
func verifyArchiveChecksums(expectedMd5 string, md5Hash hash.Hash, expectedChecksum string, checksumHash hash.Hash) s3err.ErrorCode {
	if md5Hash != nil {
		expected, err := base64.StdEncoding.DecodeString(expectedMd5)
		if err != nil {
			return s3err.ErrInvalidDigest
		}
		if sum := md5Hash.Sum(nil); !bytes.Equal(expected, sum) {
			return s3err.ErrBadDigest
		}
	}
	if checksumHash != nil && expectedChecksum != "" {
		if sum := base64.StdEncoding.EncodeToString(checksumHash.Sum(nil)); expectedChecksum != sum {
			return s3err.ErrBadDigest
		}
	}
	return s3err.ErrNone
}

// scrubArchiveChecksums removes request checksums that describe the archive
// body; members are validated against their own bytes.
func scrubArchiveChecksums(r *http.Request) {
	isChecksumHeader := func(k string) bool {
		k = strings.ToLower(k)
		return k == "content-md5" || k == "x-amz-trailer" || k == "x-amz-content-sha256" ||
			strings.HasPrefix(k, "x-amz-checksum") || strings.HasPrefix(k, "x-amz-sdk-checksum")
	}
	for k := range r.Header {
		if isChecksumHeader(k) {
			delete(r.Header, k)
		}
	}
	query := r.URL.Query()
	for k := range query {
		if isChecksumHeader(k) {
			query.Del(k)
		}
	}
	r.URL.RawQuery = query.Encode()
}
