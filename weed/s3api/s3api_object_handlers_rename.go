package s3api

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3notification"
	stats_collect "github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var renameSourceConditionalHeaders = sourceConditionalHeaderNames{
	ifMatch:           s3_constants.AmzRenameSourceIfMatch,
	ifNoneMatch:       s3_constants.AmzRenameSourceIfNoneMatch,
	ifModifiedSince:   s3_constants.AmzRenameSourceIfModifiedSince,
	ifUnmodifiedSince: s3_constants.AmzRenameSourceIfUnmodifiedSince,
}

// RenameObjectHandler implements RenameObject:
//
//	PUT /{bucket}/{destination key}?renameObject
//	x-amz-rename-source: /{bucket}/{source key}
//
// The object is moved by the filer's AtomicRenameEntry, so its bytes are never
// read or rewritten and its metadata (ETag, tags, SSE keys) travels unchanged.
// x-amz-client-token travels with it too, so a rename whose response was lost
// answers its own retry instead of the NoSuchKey its vanished source would give.
// Versioned buckets are rejected: the move would have to rebuild the .versions
// chain, and AWS itself only offers RenameObject on directory buckets, which
// cannot be versioned.
func (s3a *S3ApiServer) RenameObjectHandler(w http.ResponseWriter, r *http.Request) {
	bucket, dstObject := s3_constants.GetBucketAndObject(r)

	candidates, errCode := renameSourceCandidates(r, bucket)
	if errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}
	srcObject := s3a.pickRenameSource(bucket, candidates)

	glog.V(3).Infof("RenameObjectHandler %s: %s => %s", bucket, srcObject, dstObject)

	if len(dstObject) > s3_constants.MaxS3ObjectKeyLength {
		s3err.WriteErrorResponse(w, r, s3err.ErrKeyTooLongError)
		return
	}
	if err := s3a.validateTableBucketObjectPath(bucket, dstObject); err != nil {
		s3err.WriteErrorResponse(w, r, s3err.ErrAccessDenied)
		return
	}
	if errCode := s3a.checkVersionFileWrite(bucket, dstObject, "RenameObjectHandler"); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}
	// The object keeps its version id, or the lack of one, which does not fit such a name.
	if s3a.hasVersionFileName(dstObject) {
		s3err.WriteErrorResponse(w, r, s3err.ErrAccessDenied)
		return
	}
	// A trailing slash names a directory, and renaming one would move a whole
	// subtree rather than an object.
	if strings.HasSuffix(dstObject, "/") {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRequest)
		return
	}
	if strings.HasSuffix(srcObject, "/") {
		s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchKey)
		return
	}
	if srcObject == dstObject {
		s3err.WriteErrorResponse(w, r, s3err.ErrRenameDestinationSameAsSource)
		return
	}

	// The route's Auth middleware only authorized the destination, because that
	// is what the request URL names. The source arrives in a header and loses
	// its key, so it needs both read and delete permission checked here.
	if errCode := s3a.authorizeRenameSource(r, bucket, srcObject); errCode != s3err.ErrNone {
		// Same tag-conditioned-Allow deferral as the copy path: the first
		// phase ran without the source's tags, so a tag-gated Allow can still
		// grant both the read and the delete the rename performs.
		recheck := s3a.recheckPolicyForKeyWithLookup(r, http.MethodGet, bucket, srcObject, "", string(s3_constants.ACTION_READ), "RenameObjectHandler")
		if recheck == s3err.ErrNone {
			recheck = s3a.recheckPolicyForKeyWithLookup(renameSourceRequest(r), http.MethodDelete, bucket, srcObject, "", string(s3_constants.ACTION_WRITE), "RenameObjectHandler")
		}
		if errCode = recheckedErrorCode(errCode, recheck); errCode != s3err.ErrNone {
			s3err.WriteErrorResponse(w, r, errCode)
			return
		}
	}

	versioningState, err := s3a.getVersioningState(bucket)
	if err != nil {
		if errors.Is(err, filer_pb.ErrNotFound) {
			s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchBucket)
			return
		}
		glog.Errorf("RenameObjectHandler: versioning state for bucket %s: %v", bucket, err)
		s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		return
	}
	if versioningState != "" {
		s3err.WriteErrorResponse(w, r, s3err.ErrNotImplemented)
		return
	}

	clientToken := r.Header.Get(s3_constants.AmzClientToken)
	renameSource := r.Header.Get(s3_constants.AmzRenameSource)

	var renamed *filer_pb.Entry
	var renamedTsNs int64
	errCode = s3a.withRenameWriteLocks(bucket, srcObject, dstObject, func() s3err.ErrorCode {
		if errCode := s3a.checkInPlaceWrite(bucket); errCode != s3err.ErrNone {
			return errCode
		}
		// The move runs on the default filer, so the source is read there too —
		// a routed read could miss an entry the rename can still reach.
		srcDir, srcName := util.FullPath(s3a.toFilerPath(bucket, srcObject)).DirAndName()
		entry, err := s3a.getEntry(srcDir, srcName)
		read, srcIsPrefixObject := entry, entry.IsPrefixObject()
		entry = prefixObjectSource(entry, srcObject)
		srcErrCode := classifyCopySourceError(entry, err)

		dstEntry, errCode := s3a.lookupRenameDestination(bucket, dstObject)
		if errCode != s3err.ErrNone {
			return errCode
		}
		if errCode, settled := retryRenameDecision(dstEntry, clientToken, renameSource, dstObject, srcErrCode); settled {
			return errCode
		}
		if srcErrCode != s3err.ErrNone {
			return srcErrCode
		}
		if errCode := s3a.recheckCopySourcePolicy(r, bucket, srcObject, "", entry.Extended, "RenameObjectHandler"); errCode != s3err.ErrNone {
			return errCode
		}
		// The rename also deletes the source; a tag-gated Deny on the delete
		// applies the same way it does to a direct DELETE.
		if errCode := s3a.recheckPolicyWithObjectEntry(objectKeyPolicyRequest(renameSourceRequest(r), http.MethodDelete, bucket, srcObject, ""), bucket, srcObject, string(s3_constants.ACTION_WRITE), entry.Extended, "RenameObjectHandler"); errCode != s3err.ErrNone {
			return errCode
		}
		// The rename replaces the destination, as a PUT of that key does.
		if dstEntry != nil {
			if errCode := s3a.recheckPolicyWithObjectEntry(r, bucket, dstObject, string(s3_constants.ACTION_WRITE), dstEntry.Extended, "RenameObjectHandler"); errCode != s3err.ErrNone {
				return errCode
			}
		}
		if errCode := s3a.authorizeRenamedObject(r, bucket, dstObject, entry, dstEntry); errCode != s3err.ErrNone {
			return errCode
		}
		if errCode := validateSourceConditionalHeaders(r, entry, renameSourceConditionalHeaders); errCode != s3err.ErrNone {
			return errCode
		}
		if errCode := s3a.checkConditionalHeaders(r, bucket, dstObject); errCode != s3err.ErrNone {
			return errCode
		}

		// AtomicRenameEntry moves a directory by moving everything under it, and the keys
		// nested under either end of this rename are not part of what is being renamed.
		keyHoldsNestedKeys := srcIsPrefixObject || (dstEntry != nil && dstEntry.IsDirectory)
		var stored *filer_pb.Entry
		if keyHoldsNestedKeys {
			stored = cloneProtoEntry(read)
		}
		if entry, errCode = s3a.stampRenameSource(bucket, srcObject, dstObject, entry, clientToken, renameSource, keyHoldsNestedKeys); errCode != s3err.ErrNone {
			return errCode
		}
		errCode = s3a.renameObjectEntry(r.Context(), bucket, srcObject, dstObject, entry, stored)
		if errCode == s3err.ErrNone {
			renamed, renamedTsNs = entry, time.Now().UnixNano()
		}
		return errCode
	})
	if errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	// a retry answered from the rename that already happened publishes nothing;
	// the move returns no filer stamp, so the events take the gateway's clock,
	// read under the rename's locks
	if renamed != nil {
		s3a.publishObjectEvent(r,
			s3notification.Event{Name: s3notification.EventObjectRemovedDelete, Bucket: bucket, Key: srcObject, LogTsNs: renamedTsNs},
			s3notification.Event{Name: s3notification.EventObjectCreatedPut, Bucket: bucket, Key: dstObject,
				Size: int64(filer.FileSize(renamed)), ETag: s3a.getObjectETag(renamed), LogTsNs: renamedTsNs},
		)
	}
	stats_collect.RecordBucketActiveTime(bucket)
	writeSuccessResponseEmpty(w, r)
}

// renameSourceCandidates reads x-amz-rename-source into the source keys it may
// mean, best guess first.
//
// AWS spells the source both ways: its CLI, Java and Rust examples pass a bare
// key, while a second CLI example and the boto3 conditional example pass
// bucket/key. A value is therefore read as a literal key first — that is the
// form AWS leads with, and it is the only reading that can never name the wrong
// object — and, when it is prefixed with the request's own bucket, as that
// bucket-qualified form second. There is no cross-bucket reading: RenameObject
// moves within one bucket, and the filer refuses to move an entry between two.
func renameSourceCandidates(r *http.Request, bucket string) ([]string, s3err.ErrorCode) {
	rawSource := r.Header.Get(s3_constants.AmzRenameSource)
	if rawSource == "" {
		return nil, s3err.ErrInvalidRenameSource
	}
	// PathUnescape, not QueryUnescape: the value is a path, where '+' is a
	// literal plus and not a space.
	source, err := url.PathUnescape(rawSource)
	if err != nil {
		source = rawSource
	}

	// NormalizeObjectKey drops the leading slash both forms may carry.
	source = s3_constants.NormalizeObjectKey(source)
	if source == "" {
		return nil, s3err.ErrInvalidRenameSource
	}

	// `.`/`..` segments are collapsed by the filer's path join, so a reading
	// carrying them is dropped as the request URL's own key is refused.
	var candidates []string
	if s3_constants.IsValidObjectKey(source) {
		candidates = append(candidates, source)
	}
	if qualified := strings.TrimPrefix(source, bucket+"/"); qualified != source && qualified != "" && s3_constants.IsValidObjectKey(qualified) {
		candidates = append(candidates, qualified)
	}
	if len(candidates) == 0 {
		return nil, s3err.ErrInvalidRenameSource
	}
	return candidates, s3err.ErrNone
}

// pickRenameSource resolves which reading of the source header the bucket
// actually holds. A single candidate is returned unprobed, so the common bare
// key costs no extra lookup; when both readings are possible the one the bucket
// holds wins, and when neither does the last is reported missing.
//
// Only a proven absence moves on to the next reading. A path that holds
// something the rename cannot move — a directory, say — is still the path the
// caller named, and answering for it beats renaming a different object under
// the other reading; so is a path whose lookup merely failed, since a blip must
// not be able to redirect a rename.
func (s3a *S3ApiServer) pickRenameSource(bucket string, candidates []string) string {
	for _, candidate := range candidates[:len(candidates)-1] {
		// A trailing slash never names an object, and never reaches a usable
		// directory/name split either.
		if strings.HasSuffix(candidate, "/") {
			continue
		}
		srcDir, srcName := util.FullPath(s3a.toFilerPath(bucket, candidate)).DirAndName()
		entry, err := s3a.getEntry(srcDir, srcName)
		if !renameSourceAbsent(entry, err) {
			return candidate
		}
	}
	return candidates[len(candidates)-1]
}

// renameSourceAbsent reports whether a lookup proved the candidate absent. Only
// the filer saying so counts; a lookup that failed for any other reason is not
// a proof of absence.
func renameSourceAbsent(entry *filer_pb.Entry, err error) bool {
	if entry != nil {
		return false
	}
	return err == nil || errors.Is(err, filer_pb.ErrNotFound) || status.Code(err) == codes.NotFound
}

// renameSourceRequest is the request for the delete of the source, whose condition has a
// header of its own: If-Match is that of the destination.
func renameSourceRequest(r *http.Request) *http.Request {
	return requestWithIfMatch(r, r.Header.Get(s3_constants.AmzRenameSourceIfMatch))
}

func (s3a *S3ApiServer) authorizeRenameSource(r *http.Request, bucket, srcObject string) s3err.ErrorCode {
	if s3a.iam == nil || !s3a.iam.isEnabled() {
		return s3err.ErrNone
	}
	var identity *Identity
	if id, ok := s3_constants.GetIdentityFromContext(r).(*Identity); ok {
		identity = id
	}
	// The rename both reads the source object and removes it from its key.
	if errCode := s3a.iam.AuthorizeCopySource(r, identity, bucket, srcObject, ""); errCode != s3err.ErrNone {
		return errCode
	}
	return s3a.iam.AuthorizeObjectDelete(renameSourceRequest(r), identity, bucket, srcObject, "")
}

// renameTokenValidity bounds how long a committed rename answers for its own
// retry. An SDK gives up retrying long before this, so the window covers every
// retry there is, while a token that comes back days later no longer stands in
// for a move the caller means to happen now.
const renameTokenValidity = 24 * time.Hour

// renameToken is what a rename leaves on the object it moves, so that the same
// request replayed after its response was lost can be answered from the
// destination instead of from a source that is no longer there.
//
// Source is the x-amz-rename-source header as it was sent. A retry resends the
// request byte for byte, so equality on the raw value recognises it, and any
// other value is the token used for a different rename. Dest is the key the
// rename wrote, which tells a token that travelled here some other way - on a
// CopyObject of a renamed object, say - from one this rename left.
type renameToken struct {
	Token  string `json:"token"`
	Source string `json:"source"`
	Dest   string `json:"dest"`
	Unix   int64  `json:"unix"`
}

type renameTokenVerdict int

const (
	// renameTokenUnrelated: the destination carries no live token of this request's.
	renameTokenUnrelated renameTokenVerdict = iota
	// renameTokenSameRequest: this very rename already committed here.
	renameTokenSameRequest
	// renameTokenReused: the same token was sent for a different rename.
	renameTokenReused
)

// classifyRenameToken reads what the destination object says about a request
// carrying clientToken.
func classifyRenameToken(dstEntry *filer_pb.Entry, clientToken, renameSource, dstObject string) renameTokenVerdict {
	if clientToken == "" || dstEntry == nil {
		return renameTokenUnrelated
	}
	stamped, found := dstEntry.Extended[s3_constants.SeaweedFSRenameToken]
	if !found {
		return renameTokenUnrelated
	}
	var token renameToken
	if err := json.Unmarshal(stamped, &token); err != nil {
		glog.Warningf("RenameObject: unreadable rename token on %s: %v", dstEntry.Name, err)
		return renameTokenUnrelated
	}
	if token.Token != clientToken || token.Dest != dstObject || time.Since(time.Unix(token.Unix, 0)) > renameTokenValidity {
		return renameTokenUnrelated
	}
	if token.Source != renameSource {
		return renameTokenReused
	}
	return renameTokenSameRequest
}

// retryRenameDecision says what to do with a request whose destination carries
// a rename token. settled=true means the request is answered (return errCode);
// settled=false means continue with the rename.
//
// A reused token is refused. A token from this very rename is answered as
// success only when the source is gone — the move already committed and only
// its response was lost. A source that is back is not that retry: the move is
// still to be made, and making it is what leaves the caller where it asked to
// be, so the decision falls through and the rename proceeds.
func retryRenameDecision(dstEntry *filer_pb.Entry, clientToken, renameSource, dstObject string, srcErrCode s3err.ErrorCode) (s3err.ErrorCode, bool) {
	switch classifyRenameToken(dstEntry, clientToken, renameSource, dstObject) {
	case renameTokenReused:
		return s3err.ErrIdempotentParameterMismatch, true
	case renameTokenSameRequest:
		if srcErrCode == s3err.ErrNoSuchKey {
			return s3err.ErrNone, true
		}
	}
	return s3err.ErrNone, false
}

// markRenameToken puts the client token on the entry the rename moves.
func markRenameToken(srcEntry *filer_pb.Entry, clientToken, renameSource, dstObject string) error {
	stamped, err := json.Marshal(renameToken{Token: clientToken, Source: renameSource, Dest: dstObject, Unix: time.Now().Unix()})
	if err != nil {
		return err
	}
	if srcEntry.Extended == nil {
		srcEntry.Extended = make(map[string][]byte)
	}
	srcEntry.Extended[s3_constants.SeaweedFSRenameToken] = stamped
	return nil
}

// keepRenamedContentType stores the type that readers get for srcEntry on it, if they
// would get another one under the name of dstObject. It reports whether it did.
func keepRenamedContentType(srcEntry *filer_pb.Entry, dstObject string) bool {
	if len(srcEntry.GetExtended()["Content-Type"]) > 0 || cmp.Or(srcEntry.GetAttributes().GetMime(), octetStream) != octetStream {
		return false // it is stored, and moves with the entry
	}
	contentType := copySourceContentType(srcEntry)
	if contentType == "" || !isSymlinkEntry(srcEntry) && contentType == cmp.Or(contentTypeOfName(dstObject), octetStream) {
		return false
	}
	if srcEntry.Attributes == nil {
		srcEntry.Attributes = &filer_pb.FuseAttributes{}
	}
	setContentType(srcEntry, dstObject, contentType)
	return true
}

// stampRenameSource records the client token, if any, and a type that the new name
// would change on the object about to be moved, so that the move carries them to the
// destination.
//
// They go on before the move rather than after it: a move that commits and then
// loses them is exactly the failure to avoid, while on a move that never happened
// they change nothing for the source. Failing to record a token costs this rename its
// idempotency and nothing else, so the move goes ahead; without its type, the object
// could be served as a page, so the rename fails.
//
// It returns the entry as the filer holds it then.
func (s3a *S3ApiServer) stampRenameSource(bucket, srcObject, dstObject string, srcEntry *filer_pb.Entry, clientToken, renameSource string, keyHoldsNestedKeys bool) (*filer_pb.Entry, s3err.ErrorCode) {
	current := cloneProtoEntry(srcEntry)

	typeKept := keepRenamedContentType(srcEntry, dstObject)
	tokenMarked := false
	if clientToken != "" {
		if err := markRenameToken(srcEntry, clientToken, renameSource, dstObject); err != nil {
			glog.Errorf("RenameObject %s: rename token for %s: %v", bucket, srcObject, err)
		} else {
			tokenMarked = true
		}
	}

	// renameKeyHoldingNestedKeys writes the destination out of this entry, so both
	// reach it without a write of their own.
	if keyHoldsNestedKeys || !typeKept && !tokenMarked {
		return srcEntry, s3err.ErrNone
	}

	// AtomicRenameEntry moves the entry as the filer holds it. The condition keeps
	// the write off an object that another writer changed in the meantime.
	srcDir, _ := util.FullPath(s3a.toFilerPath(bucket, srcObject)).DirAndName()
	var stamped *filer_pb.UpdateEntryResponse
	err := s3a.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) (err error) {
		stamped, err = filer_pb.UpdateEntryWithResponse(context.Background(), client, &filer_pb.UpdateEntryRequest{
			Directory: srcDir,
			Entry:     srcEntry,
			Condition: entryUnchanged(current),
		})
		return err
	})
	if err == nil {
		return cmp.Or(stamped.GetMetadataEvent().GetEventNotification().GetNewEntry(), current), s3err.ErrNone
	}
	glog.Warningf("RenameObject %s: record token or type on %s: %v", bucket, srcObject, err)
	if !typeKept {
		return current, s3err.ErrNone
	}
	switch status.Code(err) {
	case codes.FailedPrecondition:
		return nil, s3err.ErrConditionalRequestConflict
	case codes.NotFound:
		return nil, s3err.ErrNoSuchKey
	}
	return nil, filerErrorToS3Error(err)
}

// withRenameWriteLocks holds the object write lock of both keys across the
// precondition checks and the move. The keys are locked in a fixed order so a
// rename in the opposite direction cannot deadlock against this one.
func (s3a *S3ApiServer) withRenameWriteLocks(bucket, srcObject, dstObject string, fn func() s3err.ErrorCode) s3err.ErrorCode {
	first, second := srcObject, dstObject
	if second < first {
		first, second = second, first
	}
	return s3a.withObjectWriteLock(bucket, first, nil, func() s3err.ErrorCode {
		return s3a.withObjectWriteLock(bucket, second, nil, fn)
	})
}

// lookupRenameDestination reads what the destination key already holds. A key
// nothing lives at is the ordinary case and comes back as a nil entry.
//
// The move overwrites an existing destination object. A directory there is not a
// conflict: it means other keys are nested under the destination key, and the
// object goes onto the directory they live in, the way a PutObject of that key
// would put it there.
func (s3a *S3ApiServer) lookupRenameDestination(bucket, dstObject string) (*filer_pb.Entry, s3err.ErrorCode) {
	dstDir, dstName := util.FullPath(s3a.toFilerPath(bucket, dstObject)).DirAndName()

	// AtomicRenameEntry and the retry token it carries land on the default
	// filer, so the destination is read there too — a routed read can miss
	// both until replication.
	entry, err := s3a.getEntry(dstDir, dstName)
	if err != nil {
		if errors.Is(err, filer_pb.ErrNotFound) {
			return nil, s3err.ErrNone
		}
		glog.Errorf("RenameObject %s: destination %s: %v", bucket, dstObject, err)
		return nil, s3err.ErrInternalError
	}
	return entry, s3err.ErrNone
}

// renameObjectEntry moves the source while the filer holds it as srcEntry, which the
// policies were checked on, or, given the source as stored, writes the destination out of
// srcEntry and removes the source.
func (s3a *S3ApiServer) renameObjectEntry(ctx context.Context, bucket, srcObject, dstObject string, srcEntry, stored *filer_pb.Entry) s3err.ErrorCode {
	srcDir, srcName := util.FullPath(s3a.toFilerPath(bucket, srcObject)).DirAndName()
	dstDir, dstName := util.FullPath(s3a.toFilerPath(bucket, dstObject)).DirAndName()

	if stored != nil {
		return s3a.renameKeyHoldingNestedKeys(ctx, bucket, srcObject, dstObject, srcEntry, stored)
	}

	// A PUT of a key nested under either key holds the lock of its own key only, and
	// can make a directory of the source or the destination in the meantime. A routed
	// write of the source does not take the lock at all.
	var changed error
	err := s3a.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		_, err := client.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{
			OldDirectory:            srcDir,
			OldName:                 srcName,
			NewDirectory:            dstDir,
			NewName:                 dstName,
			FailIfSourceIsDirectory: true,
			SourceCondition:         entryUnchanged(srcEntry),
		})
		if err != nil {
			message := status.Convert(err).Message()
			if strings.HasSuffix(message, ": "+filer_pb.ErrExistingIsDirectory.Error()) || strings.HasSuffix(message, ": "+filer_pb.ErrPreconditionFailed.Error()) {
				// Final: another filer may not have that key or that write yet.
				changed = err
				return nil
			}
		}
		return err
	})
	if changed != nil {
		glog.V(1).Infof("RenameObject %s: %s => %s: %v", bucket, srcObject, dstObject, changed)
		return s3err.ErrConditionalRequestConflict
	}
	if err != nil {
		glog.Errorf("RenameObject %s: %s => %s: %v", bucket, srcObject, dstObject, err)
		if isTransientFilerError(err) {
			return s3err.ErrServiceUnavailable
		}
		// the destination's storage rule refused it, as it would a PUT there
		switch message := status.Convert(err).Message(); {
		case keptByPathRule(err), strings.HasSuffix(message, ": "+filer_pb.ErrReadOnly.Error()):
			return s3err.ErrAccessDenied
		case strings.HasSuffix(message, ": "+filer_pb.ErrEntryNameTooLong.Error()):
			return s3err.ErrKeyTooLongError
		case strings.Contains(message, filer_pb.ErrBucketDeleted.Error()):
			return s3err.ErrNoSuchBucket
		}
		return s3err.ErrInternalError
	}
	return s3err.ErrNone
}

// renameKeyHoldingNestedKeys moves an object when either key of the rename is one
// other keys are nested under. Such a key is stored on the directory those keys live
// in, which has to stay where it is, so the object's own data is written at the
// destination and then stripped off the source key - the entry survives as the plain
// directory it also is. Routed writes do not take the object write lock, so the source
// goes only while it is as stored. When it is not, or after a crash between the two
// steps, the destination is written and the source still there, which a retry settles.
func (s3a *S3ApiServer) renameKeyHoldingNestedKeys(ctx context.Context, bucket, srcObject, dstObject string, srcEntry, stored *filer_pb.Entry) s3err.ErrorCode {
	dstPath := util.FullPath(s3a.toFilerPath(bucket, dstObject))
	dstDir, dstName := dstPath.DirAndName()

	// There are no chunks to copy, and the remote object goes with the source.
	if srcEntry.IsInRemoteOnly() {
		glog.Warningf("RenameObject %s: %s is not cached and cannot be renamed to %s, as other keys are below one of them", bucket, srcObject, dstObject)
		return s3err.ErrNotImplemented
	}

	// A manifest chunk is not object data, what it holds is.
	if _, err := s3a.flattenManifestChunks(context.Background(), srcEntry); err != nil {
		glog.Errorf("RenameObject %s: resolve manifest chunks of %s: %v", bucket, srcObject, err)
		return manifestResolveErrorCode(err)
	}
	chunks, err := s3a.copyChunks(context.Background(), srcEntry, string(dstPath))
	if err != nil {
		glog.Errorf("RenameObject %s: copy chunks of %s: %v", bucket, srcObject, err)
		return s3a.mapCopyErrorToS3Error(err)
	}
	keepChunkPrecedence(chunks, srcEntry.GetChunks())
	entryChunks := s3a.manifestizeChunks(string(dstPath), bucket, 0, chunks)

	if err := s3a.mkFileOnce(context.WithoutCancel(ctx), dstDir, dstName, nil, entryChunks, func(entry *filer_pb.Entry) {
		copyEntryToTarget(entry, srcEntry)
		entry.Chunks = entryChunks
		entry.RemoteEntry = nil // describes the remote object of the source's key
		entry.HardLinkId, entry.HardLinkCounter = nil, 0
	}); err != nil {
		glog.Errorf("RenameObject %s: write %s: %v", bucket, dstObject, err)
		// Any other failure can follow a stored destination, which holds the copies.
		if mountCreateRefused(err) || errors.Is(err, errFilerConnNotReady) || errors.Is(err, filer_pb.ErrBucketDeleted) {
			s3a.deleteOrphanedChunks(context.Background(), copyOwnedChunks(srcEntry.GetChunks(), chunks, entryChunks))
		}
		return filerErrorToS3Error(err)
	}

	// The destination holds copies now, so the source's own chunks go with it.
	switch err := s3a.removeRenamedSource(bucket, srcObject, stored); {
	case errors.Is(err, errDirectoryMarkerChanged):
		glog.Warningf("RenameObject %s: %s was written while it was copied to %s", bucket, srcObject, dstObject)
		return s3err.ErrConditionalRequestConflict
	case err != nil:
		glog.Errorf("RenameObject %s: strip %s: %v", bucket, srcObject, err)
		return s3err.ErrInternalError
	}
	return s3err.ErrNone
}

// removeRenamedSource removes the source of a rename from its write owner, where a PUT of
// the key commits, unless it is no longer as stored. A rename stores on the default filer,
// so a source that the owner does not have yet is removed there.
func (s3a *S3ApiServer) removeRenamedSource(bucket, srcObject string, stored *filer_pb.Entry) error {
	ctx := context.Background()
	dir, name := util.FullPath(s3a.toFilerPath(bucket, srcObject)).DirAndName()
	// The object of a folder stays on the remote, which may not have the new one. One
	// written since the last upload has no remote entry.
	keptOnRemote := ""
	if stored.IsDirectory {
		if keptOnRemote = stored.GetRemoteEntry().GetStorageName(); keptOnRemote == "" {
			_, mounted, err := s3a.findMountedRemoteMapping(ctx, dir)
			if err != nil && !errors.Is(err, filer.ErrNotMounted) && !errors.Is(err, filer_pb.ErrNotFound) {
				return err
			}
			keptOnRemote = mounted.GetName()
		}
	}
	remove := func(owner pb.ServerAddress) (missing bool, err error) {
		routeKey := ""
		if owner != "" {
			routeKey = s3a.objectRouteKey(bucket, srcObject)
		}
		var changed bool
		err = s3a.withWriteOwnerFilerClient(owner, func(client filer_pb.SeaweedFilerClient) error {
			removeErr := s3a.removeDirectoryMarker(ctx, client, routeKey, dir, name, stored, nil, keptOnRemote)
			if changed = errors.Is(removeErr, errDirectoryMarkerChanged); !changed {
				return removeErr
			}
			_, lookupErr := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
			if missing = errors.Is(lookupErr, filer_pb.ErrNotFound); missing {
				return nil
			}
			return lookupErr
		})
		if err == nil && changed && !missing {
			err = errDirectoryMarkerChanged
		}
		return missing, err
	}
	owner := s3a.routableWriteOwner(bucket, srcObject)
	missing, err := remove(owner)
	if missing && owner != "" {
		_, err = remove("")
	}
	if errors.Is(err, errNoObjectTransaction) {
		return s3a.rmObject(ctx, dir, name, true, false)
	}
	return err
}
