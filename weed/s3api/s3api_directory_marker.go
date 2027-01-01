package s3api

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_lifecycle_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// An explicit directory marker - the key "dir/" created by PutObject on a
// trailing-slash key - is stored as the filer directory itself rather than as an
// object beside it. That makes it a poor fit for versioning: a delete marker would
// have to replace an entry that other keys live under, and the history would have to
// sit inside the directory it describes, where a listing keeps meeting it.
//
// So the key is not versioned. Deleting it does what deleting it in an unversioned
// bucket already does: the directory is removed when nothing is left under it, and
// demoted to a plain directory when children remain. Listings need no version lookup
// to tell what a directory stands for, and a bucket made of directory markers costs
// the same to list versioned as unversioned.
//
// The exception is a body past maxDirectoryMarkerContentSize, more than the entry
// holds: a versioning-enabled bucket stores it as a version, in "<dir>/.versions".
// The marker is then the null version of the key, and the pointer on that folder
// tells which of them the key holds now, as it does for any other key.

// directoryKeyHoldsVersion reports whether the key "<dir>/" holds the version that
// versionsEntry, its "<dir>/.versions" folder, names as the latest, rather than
// what the directory's own entry stores. A delete marker there is from an older
// build and leaves the key to the directory.
func directoryKeyHoldsVersion(directory, versionsEntry *filer_pb.Entry) bool {
	if versionsEntry == nil || deleteMarkerIsLatest(versionsEntry) {
		return false
	}
	if !hasLatestVersionPointer(versionsEntry) {
		// The pointer can be lost, name no file of the folder, or replicate after the
		// versions. A marker wins then.
		return !isDirectoryMarkerOnly(directory) && !nullVersionIsLatest(versionsEntry)
	}
	if !isDirectoryMarkerOnly(directory) || len(directory.Extended[s3_constants.ExtVersionIdKey]) > 0 {
		// There is no marker, or its write cleared the pointer, which a later
		// version has set again.
		return true
	}
	// A marker without a version id is from an older build, which left the pointer
	// as it was, or from before the bucket had versioning. Only the times tell the
	// order then, in seconds: at a tie the key keeps the marker.
	mtime, err := strconv.ParseInt(string(versionsEntry.Extended[s3_constants.ExtLatestVersionMtimeKey]), 10, 64)
	return err != nil || directory.GetAttributes().GetMtime() < mtime
}

// directoryKeyVersions returns the "<dir>/.versions" folder of the key object,
// nil in a bucket without versioning and for a key without one.
func (s3a *S3ApiServer) directoryKeyVersions(bucket, object string) (*filer_pb.Entry, error) {
	if versioned, err := s3a.isVersioningConfigured(bucket); err != nil || !versioned {
		return nil, err
	}
	object = s3_constants.NormalizeObjectKey(object)
	versionsEntry, err := s3a.getObjectScopedEntryRoutedByKey(bucket, object, s3a.bucketDir(bucket), object+s3_constants.VersionsFolder)
	if err != nil && isObjectEntryMiss(err) {
		return nil, nil
	}
	return versionsEntry, err
}

// directoryKeyReadsVersion reports whether a read of the key object, whose directory
// has the entry directory, is one of a version: the one versionId names, or the one
// the key holds now. The null version is the directory's own entry.
func (s3a *S3ApiServer) directoryKeyReadsVersion(bucket, object, versionId string, directory *filer_pb.Entry) (bool, error) {
	switch versionId {
	case "null":
		return false, nil
	case "":
		versionsEntry, err := s3a.directoryKeyVersions(bucket, object)
		if err != nil {
			return false, err
		}
		return s3a.directoryKeyReadsVersionIn(bucket, object, directory, versionsEntry)
	}
	return s3a.isVersioningConfigured(bucket)
}

// directoryKeyReadsVersionIn reports whether the key object holds a version now,
// with versionsEntry as its "<dir>/.versions" folder.
func (s3a *S3ApiServer) directoryKeyReadsVersionIn(bucket, object string, directory, versionsEntry *filer_pb.Entry) (bool, error) {
	if !directoryKeyHoldsVersion(directory, versionsEntry) {
		return false, nil
	}
	if hasLatestVersionPointer(versionsEntry) {
		return true, nil
	}
	// Only the folder's files tell whether there is a version.
	latest, err := s3a.getLatestObjectVersion(bucket, object)
	if err != nil {
		if isObjectEntryMiss(err) {
			err = nil
		}
		return false, err
	}
	return string(latest.Extended[s3_constants.ExtDeleteMarkerKey]) != "true", nil
}

// directoryKeyListEntry returns what a listing shows for the key "<dir>/" while it
// holds a version: the directory's entry with the size, the time and the metadata of
// that version. directory is nil when the key is not to be listed, and the answer is
// nil then, and while the key holds no version.
func (s3a *S3ApiServer) directoryKeyListEntry(bucket, dir string, directory, versionsEntry *filer_pb.Entry, useCached bool) (*filer_pb.Entry, error) {
	if directory == nil || !directoryKeyHoldsVersion(directory, versionsEntry) {
		return nil, nil
	}
	object := strings.TrimPrefix(dir, s3a.bucketPrefix(bucket)) + "/"
	version, err := s3a.getLatestVersionEntryFromDirectoryEntry(bucket, object, versionsEntry, useCached)
	if errors.Is(err, ErrDeleteMarker) || isFilerNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("resolve %s: %w", object, err)
	}
	if version.IsDirectory {
		return nil, nil // the marker, as the version the pointer names is gone
	}
	attributes := &filer_pb.FuseAttributes{
		FileSize: filer.FileSize(version),
		Mtime:    version.GetAttributes().GetMtime(),
		Md5:      version.GetAttributes().GetMd5(),
		Mime:     version.GetAttributes().GetMime(),
	}
	if attributes.Mime == "" {
		attributes.Mime = s3_constants.FolderMimeType
	}
	return &filer_pb.Entry{Name: directory.Name, IsDirectory: true, Attributes: attributes, Extended: version.Extended}, nil
}

// putDirectoryMarkerOver writes marker for the key object, while cond holds for the
// directory's entry, and makes it what the key holds in place of the version that
// versionsEntry, its "<dir>/.versions" folder, points to. One transaction does both:
// a marker with a retention that is stored without clearing the pointer refuses the
// retry that would clear it. It answers errDirectoryMarkerChanged when the folder is
// not as read, or the version in it that guard is on, ErrPreconditionFailed when cond
// fails, and errNoObjectTransaction on a filer without transactions.
func (s3a *S3ApiServer) putDirectoryMarkerOver(ctx context.Context, bucket, object string, marker *filer_pb.Entry, cond *filer_pb.WriteCondition, versionsEntry *filer_pb.Entry, guard replaceGuard) (logTsNs int64, err error) {
	if guard.current == nil {
		guard = replaceGuard{current: entryUnchanged(versionsEntry), currentKey: s3a.toFilerPath(bucket, object+s3_constants.VersionsFolder)}
	}
	request, conditionKey, altKey := guard.inRequest(nil, "")
	filePath := strings.TrimSuffix(s3a.toFilerPath(bucket, object), "/")
	req := routedPutRequest(s3a.objectRouteKey(bucket, object), filePath, filePath, marker, request, conditionKey, altKey, altKey != "", cond, "", s3a.suspendedNullFinalize(bucket, object))
	req.RequestId = uuid.NewString()
	var resp *filer_pb.ObjectTransactionResponse
	err = s3a.withWriteOwnerFilerClient(s3a.objectWriteOwner(bucket, object), func(client filer_pb.SeaweedFilerClient) (err error) {
		resp, err = sendObjectTransaction(ctx, client, req)
		return err
	})
	switch {
	case err != nil:
		return 0, err
	case resp.ErrorCode == filer_pb.FilerError_PRECONDITION_FAILED && resp.FailedMutation == nil:
		return 0, errDirectoryMarkerChanged
	case resp.GetFailedMutation() > 0:
		// The filer stored the marker before a later step failed.
		glog.Warningf("putDirectoryMarkerOver: marker %s/%s is stored, clearing the older version as the latest again: %s", bucket, object, resp.Error)
		return 0, s3a.makeDirectoryMarkerCurrentOver(ctx, bucket, object, versionsEntry)
	}
	if sentinel := filer_pb.FilerErrorToSentinel(resp.ErrorCode); sentinel != nil {
		return 0, sentinel
	}
	if resp.Error != "" {
		return 0, errors.New(resp.Error)
	}
	return resp.LogTsNs, nil
}

// updateDirectoryMarker replaces the marker current of the key object, in dir, with
// updated, and makes it what the key holds. versionsEntry is the "<dir>/.versions"
// folder, and holdsVersion tells that the key holds the version it points to.
func (s3a *S3ApiServer) updateDirectoryMarker(ctx context.Context, bucket, object, dir string, updated, current, versionsEntry *filer_pb.Entry, holdsVersion bool) (logTsNs int64, err error) {
	if holdsVersion {
		if logTsNs, err = s3a.putDirectoryMarkerOver(ctx, bucket, object, updated, entryUnchanged(current), versionsEntry, replaceGuard{}); !errors.Is(err, errNoObjectTransaction) {
			return logTsNs, err
		}
	} else if err = s3a.makeDirectoryMarkerCurrentOver(ctx, bucket, object, versionsEntry); err != nil {
		// A marker of an older build can have a pointer older than itself beside
		// it, which wins over a marker with an id. It goes first, so that the
		// marker is what the key holds whether or not the update succeeds.
		return 0, err
	}
	resp, err := s3a.conditionalUpdateEntry(context.Background(), dir, updated, current)
	if err == nil && holdsVersion {
		err = s3a.makeDirectoryMarkerCurrentOver(ctx, bucket, object, versionsEntry)
	}
	return resp.GetLogTsNs(), err
}

// makeDirectoryMarkerCurrentOver makes the marker just written what its key holds, as
// a write in a suspended bucket does, not the version the key held until then with
// versionsEntry as its "<dir>/.versions" folder. The PUT of a version does not take
// the object write lock: one that was written since is the newer write, and stays
// what the key holds.
func (s3a *S3ApiServer) makeDirectoryMarkerCurrentOver(ctx context.Context, bucket, object string, versionsEntry *filer_pb.Entry) error {
	replaced := versionsEntry.GetExtended()[s3_constants.ExtLatestVersionFileNameKey]
	for range directoryMarkerRemoveAttempts {
		if !hasLatestVersionPointer(versionsEntry) || !bytes.Equal(replaced, versionsEntry.Extended[s3_constants.ExtLatestVersionFileNameKey]) {
			return nil
		}
		resp, err := s3a.objectTxnOnFiler(ctx, s3a.objectWriteOwner(bucket, object), &filer_pb.ObjectTransactionRequest{
			LockKey:      s3a.toFilerPath(bucket, object),
			RouteKey:     s3a.objectRouteKey(bucket, object),
			ConditionKey: s3a.toFilerPath(bucket, object+s3_constants.VersionsFolder),
			Condition:    entryUnchanged(versionsEntry),
			Mutations:    s3a.suspendedNullFinalize(bucket, object),
		})
		switch {
		case status.Code(err) == codes.Unimplemented:
			// A filer that predates transactions takes the change under the object
			// write lock, which the caller holds.
			return s3a.updateIsLatestFlagsForSuspendedVersioning(ctx, bucket, object)
		case err != nil:
			return err
		case resp.ErrorCode == filer_pb.FilerError_PRECONDITION_FAILED:
			if versionsEntry, err = s3a.directoryKeyVersions(bucket, object); err != nil {
				return err
			}
			continue
		case resp.Error != "":
			return errors.New(resp.Error)
		}
		return nil
	}
	return errDirectoryMarkerChanged
}

// isDirectoryMarkerEntry reports whether a directory entry holds the marker of
// "<dir>/". The object "dir" (a prefix object), a file promoted to a directory
// and data kept only remotely belong to the key without the slash instead.
func isDirectoryMarkerEntry(entry *filer_pb.Entry) bool {
	return entry != nil && entry.IsDirectory && !entry.IsPrefixObject() && len(entry.GetChunks()) == 0 && !entry.IsInRemoteOnly()
}

// deleteDirectoryMarker removes the key "<dir>/". Callers hold the object write lock,
// but completing a multipart upload of the object "dir" on its write owner does not
// take it, and stores the object on the same directory entry: the removal commits on
// the filer only while that entry is still the marker it decided about (see
// removeDirectoryMarker). expiration is the lifecycle request a delete carries
// out, nil for a client's: it removes only the entry of the identity that request
// validated, answering ErrNoSuchKey for another, as the object write lock can
// lapse meanwhile, and ErrNotImplemented on a filer that cannot check it. It
// also refuses with ErrPreconditionFailed a stale history that holds anything
// but delete markers. check, nil for none, checks the condition of the delete,
// and reports whether the object it is about is gone.
func (s3a *S3ApiServer) deleteDirectoryMarker(r *http.Request, bucket, object string, expiration *s3_lifecycle_pb.LifecycleDeleteRequest, check func() (gone bool, code s3err.ErrorCode)) s3err.ErrorCode {
	governanceBypassAllowed := s3a.evaluateGovernanceBypassRequest(r, bucket, object)
	objectLockEnabled, err := s3a.isObjectLockEnabled(bucket)
	if err != nil {
		glog.Errorf("deleteDirectoryMarker: cannot read the object lock of %s: %v", bucket, err)
		return s3err.ErrInternalError
	}

	trimmedObject := strings.TrimSuffix(strings.TrimPrefix(object, "/"), "/")
	markerDir := s3a.bucketDir(bucket) + "/" + trimmedObject

	holdsObject := false
	entry, err := s3a.getObjectEntryRoutedByKey(bucket, trimmedObject)
	switch {
	case errors.Is(err, filer_pb.ErrNotFound):
	case err != nil:
		// The entry may be a file a child write promoted to a directory, whose data
		// belongs to the key without the trailing slash. Deleting without knowing
		// would destroy it, so fail and leave the retry to the client.
		glog.Errorf("deleteDirectoryMarker: cannot read %s/%s: %v", bucket, object, err)
		return s3err.ErrInternalError
	default:
		remove, code := s3a.checkDirectoryMarker(r, entry, bucket, object, governanceBypassAllowed)
		if code != s3err.ErrNone || !remove && expiration != nil {
			return code
		}
		// The object "dir" stays, but "dir/" can have versions of its own.
		holdsObject = !remove
	}
	found := err == nil

	// During a ring change the key's prior owner may hold an entry the new owner
	// has not received yet, so it is checked and deleted on that filer as well.
	owner := s3a.routableWriteOwner(bucket, trimmedObject)
	dir, name := util.FullPath(markerDir).DirAndName()
	var priorOwner pb.ServerAddress
	if prior := s3a.priorWriteOwner(bucket, trimmedObject); prior != "" && prior != owner {
		probeCtx, cancel := s3a.routedProbeContext(prior)
		priorEntry, priorErr := s3a.lookupEntryOnFiler(probeCtx, prior, dir, name)
		cancel()
		switch {
		case errors.Is(priorErr, filer_pb.ErrNotFound):
		case priorErr != nil:
			glog.Errorf("deleteDirectoryMarker: cannot read %s/%s on prior owner %s: %v", bucket, object, prior, priorErr)
			return s3err.ErrInternalError
		default:
			remove, code := s3a.checkDirectoryMarker(r, priorEntry, bucket, object, governanceBypassAllowed)
			if code != s3err.ErrNone {
				return code
			}
			if remove {
				priorOwner = prior
			}
		}
	}
	if !found && priorOwner == "" {
		return s3err.ErrNone // deleting a key that is not there is a success
	}

	if gone, code := s3a.dropDirectoryKeyHistory(r, bucket, trimmedObject, governanceBypassAllowed, expiration, check); gone || code != s3err.ErrNone {
		return code
	}
	if holdsObject {
		return s3err.ErrNone
	}

	// Each delete checks the entry of the filer it runs on, which a failover can
	// make another filer than the one read above. A nonempty marker is demoted by
	// a read and an update that must find it there too. A filer that misses is
	// not sent the delete: it would pass it on to the key's write owner, which
	// applies it without these checks.
	refused := s3err.ErrNone
	missed := false
	guard := s3a.directoryMarkerCondition(r, bucket, object, objectLockEnabled)
	// routeKey is the key's on its write owner, so a transaction that fails over to
	// another filer is passed on to it, and empty on a prior owner or without a ring.
	deleteMarker := func(routeKey string) func(client filer_pb.SeaweedFilerClient) error {
		return func(client filer_pb.SeaweedFilerClient) error {
			for attempt := 1; ; attempt++ {
				resp, lookupErr := filer_pb.LookupEntry(r.Context(), client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
				switch {
				case errors.Is(lookupErr, filer_pb.ErrNotFound):
					// After the first read, the entry was deleted here meanwhile.
					missed = attempt == 1
					return nil
				case lookupErr != nil:
					return lookupErr
				}
				if expiration != nil && !identityMatches(computeEntryIdentity(resp.Entry), expiration.ExpectedIdentity) {
					refused = s3err.ErrNoSuchKey
					return nil
				}
				if remove, code := s3a.checkDirectoryMarker(r, resp.Entry, bucket, object, governanceBypassAllowed); !remove {
					refused = code
					return nil
				}
				err := s3a.removeDirectoryMarker(r.Context(), client, routeKey, dir, name, resp.Entry, guard, "")
				switch {
				case errors.Is(err, errNoObjectTransaction) && expiration != nil:
					// The plain delete relies on the object write lock, which an
					// expiration may have outlasted.
					refused = s3err.ErrNotImplemented
					return nil
				case errors.Is(err, errNoObjectTransaction):
					// A filer that predates transactions commits no write off the object
					// write lock either: those writes are transactions too.
					return s3a.deleteUnversionedObjectWithClient(r.Context(), client, bucket, object, false)
				case errors.Is(err, errDirectoryMarkerChanged) && attempt < directoryMarkerRemoveAttempts:
					// The entry changed after the check; the next one decides again.
					continue
				}
				return err
			}
		}
	}
	ownerRouteKey := ""
	if owner != "" {
		ownerRouteKey = s3a.objectRouteKey(bucket, trimmedObject)
	}
	if err := s3a.withWriteOwnerFilerClient(owner, deleteMarker(ownerRouteKey)); err != nil {
		glog.Errorf("deleteDirectoryMarker: failed to delete %s/%s: %v", bucket, object, err)
		return s3err.ErrInternalError
	}
	if refused != s3err.ErrNone {
		return refused
	}
	if priorOwner == "" {
		if missed {
			// The entry read above is on a filer this delete did not reach.
			glog.Errorf("deleteDirectoryMarker: %s/%s is not on the filer the delete reached", bucket, object)
			return s3err.ErrInternalError
		}
		return s3err.ErrNone
	}
	if err := pb.WithGrpcFilerClient(false, 0, priorOwner, s3a.option.GrpcDialOption, security.FilerAdminToken, deleteMarker("")); err != nil {
		glog.Errorf("deleteDirectoryMarker: failed to delete %s/%s on prior owner %s: %v", bucket, object, priorOwner, err)
		return s3err.ErrInternalError
	}
	return refused
}

// directoryMarkerRemoveAttempts bounds the reads one delete of a marker makes of
// an entry that keeps changing.
const directoryMarkerRemoveAttempts = 3

// busyKeyDeleteTimeout bounds how long the delete of a key goes on, once it holds
// the object write lock, while other clients keep writing the key. A routed write
// does not take that lock. It is also what one request may pause for all its busy
// keys together (see withFilerRetryBudget).
var busyKeyDeleteTimeout = 5 * time.Second

// errDirectoryMarkerChanged answers a removal whose guard failed: the entry is no
// longer the marker as it was read.
var errDirectoryMarkerChanged = errors.New("the directory entry changed after it was read")

// errNoObjectTransaction answers a removal on a filer without ObjectTransaction.
var errNoObjectTransaction = errors.New("the filer has no object transactions")

// removeDirectoryMarker deletes the marker read as marker, in a transaction on the
// filer behind client, under the entry's path lock there, which the completion of
// a multipart upload of "dir" on its owner also takes. It commits only while guard
// holds, the entry still holding no object and, in a bucket with object lock, no
// lock the request cannot bypass, and only on the entry as read. The unconditioned
// delete removed an object stored on the entry after the check, with its data.
// The entry read also keeps a filer without it, such as the owner a transaction is
// passed on to from a failover filer that read it, from deleting nothing and
// reporting success. A marker other keys are nested under is demoted instead,
// under the same condition. The object that the remote storage keptOnRemote has for
// the marker stays.
func (s3a *S3ApiServer) removeDirectoryMarker(ctx context.Context, client filer_pb.SeaweedFilerClient, routeKey, dir, name string, marker *filer_pb.Entry, guard *filer_pb.WriteCondition, keptOnRemote string) error {
	lockKey := string(util.NewFullPath(dir, name))
	asRead := &filer_pb.WriteCondition{Clauses: append(slices.Clone(guard.GetClauses()),
		&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: marker})}
	resp, err := sendObjectTransaction(ctx, client, &filer_pb.ObjectTransactionRequest{
		RequestId: uuid.NewString(),
		LockKey:   lockKey,
		RouteKey:  routeKey,
		Mutations: []*filer_pb.ObjectMutation{{Type: filer_pb.ObjectMutation_DELETE, Directory: dir, Name: name, IsDeleteData: true, KeepRemoteObject: keptOnRemote != "", Condition: asRead}},
	})
	switch {
	case err != nil:
		return err
	case resp.ErrorCode == filer_pb.FilerError_PRECONDITION_FAILED:
		return errDirectoryMarkerChanged
	case ownerRefusedNonEmpty(resp):
		if !marker.IsDirectoryKeyObject() {
			// A plain directory: there is no marker metadata to remove.
			return nil
		}
	case resp.Error != "":
		return errors.New(resp.Error)
	default:
		return nil
	}

	demoted := proto.Clone(marker).(*filer_pb.Entry)
	demoted.ClearDirectoryKeyObject()
	if keptOnRemote != "" {
		demoted.RemoteEntry = &filer_pb.RemoteEntry{StorageName: keptOnRemote} // as a plain directory has it
	}
	resp, err = sendObjectTransaction(ctx, client, &filer_pb.ObjectTransactionRequest{
		RequestId: uuid.NewString(),
		LockKey:   lockKey,
		RouteKey:  routeKey,
		Mutations: []*filer_pb.ObjectMutation{{Type: filer_pb.ObjectMutation_PUT, Directory: dir, Entry: demoted, Condition: asRead}},
	})
	switch {
	case err != nil:
		return err
	case resp.ErrorCode == filer_pb.FilerError_PRECONDITION_FAILED:
		return errDirectoryMarkerChanged
	case resp.Error != "":
		return errors.New(resp.Error)
	}
	return nil
}

// dropDirectoryKeyHistory removes the history of the key "<object>/": bodies too
// large for its entry, and what an older build recorded. Leaving it behind keeps the
// key readable and in the listings, so a history that cannot be read or removed fails
// the delete rather than half finishing it. The PUT of a version does not take the
// object write lock: the history goes only while it is as it was when check passed,
// and is otherwise read and checked again.
func (s3a *S3ApiServer) dropDirectoryKeyHistory(r *http.Request, bucket, object string, governanceBypassAllowed bool, expiration *s3_lifecycle_pb.LifecycleDeleteRequest, check func() (gone bool, code s3err.ErrorCode)) (gone bool, code s3err.ErrorCode) {
	versioned, err := s3a.isVersioningConfigured(bucket)
	if err != nil {
		glog.Errorf("deleteDirectoryMarker: cannot read the versioning of %s: %v", bucket, err)
		return false, s3err.ErrInternalError
	}
	if !versioned {
		// Keys under "<object>/.versions" are objects then. They stay, and keep the
		// directory as any other child does.
		return false, s3err.ErrNone
	}
	for attempt := 1; ; attempt++ {
		history, err := s3a.getObjectScopedEntryRoutedByKey(bucket, object, s3a.toFilerPath(bucket, object), s3_constants.VersionsFolder)
		if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
			glog.Errorf("deleteDirectoryMarker: cannot read stale history of %s/%s/: %v", bucket, object, err)
			return false, s3err.ErrInternalError
		}
		if check != nil {
			if gone, code := check(); gone || code != s3err.ErrNone {
				return gone, code
			}
		}
		if err != nil || !history.IsDirectory || history.IsDirectoryKeyObject() {
			return false, s3err.ErrNone // no history, or an object "dir/.versions", which stays
		}
		names, others, code := s3a.removableHistory(r, bucket, object, governanceBypassAllowed, expiration)
		if code != s3err.ErrNone {
			return false, code
		}
		err = s3a.removeStaleHistory(r.Context(), bucket, object, history, names, others)
		switch {
		case err == nil:
			return false, s3err.ErrNone
		case errors.Is(err, errDirectoryMarkerChanged) && attempt < directoryMarkerRemoveAttempts:
			continue
		case errors.Is(err, errNoObjectTransaction) && expiration != nil:
			return false, s3err.ErrNotImplemented
		case errors.Is(err, errNoObjectTransaction):
			// Such a filer gets no write off the object write lock either.
			err = nil
			versionsDir := s3a.toFilerPath(bucket, object+"/"+s3_constants.VersionsFolder)
			for _, name := range names {
				if err = s3a.rm(r.Context(), versionsDir, name, true, false); err != nil {
					break
				}
			}
			if err == nil && others {
				updated := proto.Clone(history).(*filer_pb.Entry)
				for _, key := range latestVersionPointerKeys {
					delete(updated.Extended, key)
				}
				_, err = s3a.conditionalUpdateEntry(r.Context(), s3a.toFilerPath(bucket, object), updated, history)
			} else if err == nil {
				err = s3a.rmNotModified(r.Context(), s3a.toFilerPath(bucket, object), s3_constants.VersionsFolder, history)
			}
			if err == nil {
				return false, s3err.ErrNone
			}
		}
		glog.Errorf("deleteDirectoryMarker: failed to remove stale history of %s/%s/: %v", bucket, object, err)
		return false, s3err.ErrInternalError
	}
}

// removableHistory lists the history of the key "<object>/". All of it goes with the
// key, so each entry has to be clear of a lock of its own. others tells that the
// folder has objects of other keys as well, "<object>/.versions/x", which stay.
func (s3a *S3ApiServer) removableHistory(r *http.Request, bucket, object string, governanceBypassAllowed bool, expiration *s3_lifecycle_pb.LifecycleDeleteRequest) (names []string, others bool, code s3err.ErrorCode) {
	key := object + "/"
	versionsDir := s3a.toFilerPath(bucket, key+s3_constants.VersionsFolder)
	for startFrom := ""; ; {
		entries, isLast, err := s3a.listObjectScopedEntriesRoutedByKey(bucket, object, versionsDir, "", startFrom, false, 1000)
		if err != nil {
			glog.Errorf("deleteDirectoryMarker: cannot list history of %s/%s: %v", bucket, key, err)
			return nil, false, s3err.ErrInternalError
		}
		for _, entry := range entries {
			startFrom = entry.Name
			if versionIdFromEntry(entry) == "" {
				others = true
				continue
			}
			if expiration != nil && string(entry.Extended[s3_constants.ExtDeleteMarkerKey]) != "true" {
				return nil, false, s3err.ErrPreconditionFailed
			}
			names = append(names, entry.Name)
			versionId, named := entry.Extended[s3_constants.ExtVersionIdKey]
			if !named {
				// An entry an older build left without a version id is what this
				// removal is here to clear, but one still under a lock cannot be
				// named to check it, so judge it on what it carries itself.
				if err := s3a.enforceObjectLockOnEntry(r, entry, bucket, key, "", governanceBypassAllowed); err != nil {
					glog.V(2).Infof("deleteDirectoryMarker: unnamed history entry %s of %s/%s is locked: %v", entry.Name, bucket, key, err)
					return nil, false, s3err.ErrAccessDenied
				}
				continue
			}
			if err := s3a.enforceObjectLockProtections(r, bucket, key, string(versionId), governanceBypassAllowed); err != nil {
				if !isObjectLocked(err) {
					return nil, false, s3err.ErrInternalError
				}
				glog.V(2).Infof("deleteDirectoryMarker: version %s of %s/%s is locked: %v", versionId, bucket, key, err)
				return nil, false, s3err.ErrAccessDenied
			}
		}
		if isLast || len(entries) == 0 {
			return names, others, s3err.ErrNone
		}
	}
}

// removeStaleHistory removes the files names of the folder "<object>/.versions", and
// then the folder, or only its pointer when others are in it, in one transaction on
// the filer that takes the writes of the key "<object>/". It commits only while the
// folder is still as read in history: a version stored since is named by its pointer.
// A key written under the folder meanwhile takes another lock, and keeps the filer from
// removing the folder: errDirectoryMarkerChanged then.
func (s3a *S3ApiServer) removeStaleHistory(ctx context.Context, bucket, object string, history *filer_pb.Entry, names []string, others bool) error {
	key := object + "/"
	markerDir := s3a.toFilerPath(bucket, object)
	versionsDir := markerDir + "/" + s3_constants.VersionsFolder
	mutations := make([]*filer_pb.ObjectMutation, 0, len(names)+1)
	for _, name := range names {
		mutations = append(mutations, &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_DELETE, Directory: versionsDir, Name: name, IsDeleteData: true})
	}
	last := &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_DELETE, Directory: markerDir, Name: s3_constants.VersionsFolder, IsDeleteData: true}
	if others {
		last = &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_PATCH_EXTENDED, Directory: markerDir, Name: s3_constants.VersionsFolder, DeleteExtended: latestVersionPointerKeys}
	}
	mutations = append(mutations, last)
	req := &filer_pb.ObjectTransactionRequest{
		RequestId:    uuid.NewString(),
		LockKey:      s3a.toFilerPath(bucket, key),
		ConditionKey: versionsDir,
		Condition:    entryUnchanged(history),
		Mutations:    mutations,
	}
	owner := s3a.routableWriteOwner(bucket, key)
	if owner != "" {
		req.RouteKey = s3a.objectRouteKey(bucket, key)
	}
	var resp *filer_pb.ObjectTransactionResponse
	err := s3a.withWriteOwnerFilerClient(owner, func(client filer_pb.SeaweedFilerClient) (err error) {
		resp, err = sendObjectTransaction(ctx, client, req)
		return err
	})
	switch {
	case err != nil:
		return err
	case resp.ErrorCode == filer_pb.FilerError_PRECONDITION_FAILED, ownerRefusedNonEmpty(resp):
		return errDirectoryMarkerChanged
	case resp.Error != "":
		return errors.New(resp.Error)
	}
	return nil
}

// isDirectoryMarkerOnly reports whether entry stores the key "<dir>/" and nothing
// of the key "dir": a marker PutObject wrote, with its type, content and metadata.
// A plain directory stores neither key.
func isDirectoryMarkerOnly(entry *filer_pb.Entry) bool {
	return isDirectoryMarkerEntry(entry) && entry.IsDirectoryKeyObject()
}

// deleteObjectKey removes the key object, which has no trailing slash, of an
// unversioned bucket on the filer behind client. The entry at its path is also
// where the key "<object>/" keeps its marker, and a delete by path removed
// whatever was there: deleting an object that did not exist deleted the marker
// beside it, with its content and metadata, or stripped them off when other keys
// were nested under it. So the entry is read first and a marker is left as it
// is, the key holding nothing to delete. Anything else is removed in a
// transaction that commits only on the entry as read, under its path lock on the
// filer, which a routed PutObject and the completion of a multipart upload take
// too: when the entry changed in between, such as to a marker written once the
// object was gone, the next read decides again, a few times, and under the
// object write lock for busyKeyDeleteTimeout. A directory other keys are nested
// under loses the object it holds and stays, under the same condition.
// ifMatch, the delete's If-Match if any, is checked with it, and answered with
// errObjectPrecondition when it fails or the key holds nothing. locked tells
// that the caller holds the object write lock, which a filer without
// transactions needs for the plain delete; otherwise such a filer answers
// errNoObjectTransaction. It returns the commit's filer stamp, or 0 when the
// filer gave none.
func (s3a *S3ApiServer) deleteObjectKey(ctx context.Context, client filer_pb.SeaweedFilerClient, routeKey, bucket, object string, ifMatch *filer_pb.WriteCondition, locked bool) (int64, error) {
	if !s3_constants.IsValidBucketName(bucket) || !s3_constants.IsValidObjectKey(object) {
		return 0, errors.New("invalid bucket or object path")
	}
	target := util.NewFullPath(s3a.bucketDir(bucket), object)
	dir, name := target.DirAndName()
	giveUpAt := time.Now().Add(busyKeyDeleteTimeout)
	var previous *filer_pb.Entry
	for attempt := 1; ; attempt++ {
		var entry *filer_pb.Entry
		err := retryFilerOp(ctx, "lookup "+string(target), func() error {
			resp, lookupErr := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
			if lookupErr != nil {
				return lookupErr
			}
			entry = resp.Entry
			return nil
		})
		switch {
		case errors.Is(err, filer_pb.ErrNotFound):
			// The delete is still sent, to commit on nothing there: its stamp orders
			// the event, and a filer that holds an entry after all refuses it.
			entry = nil
		case err != nil:
			return 0, err
		}
		markerOnly := isDirectoryMarkerOnly(entry)
		if ifMatch != nil && (entry == nil || markerOnly || previous != nil && (proto.Equal(previous, entry) || !s3a.deleteConditionNames(ifMatch, entry))) {
			// Nothing is stored for the key, the condition failed on the entry as
			// it still is, so on If-Match, or the key was written with another ETag.
			return 0, errObjectPrecondition
		}

		// A marker is kept by a transaction without mutations: the owner confirms
		// it under its lock, as the lookup may have been answered by another filer,
		// and stamps the event.
		var mutations []*filer_pb.ObjectMutation
		if !markerOnly {
			mutations = []*filer_pb.ObjectMutation{{Type: filer_pb.ObjectMutation_DELETE, Directory: dir, Name: name, IsDeleteData: true}}
		}
		guard := &filer_pb.WriteCondition{Clauses: append(slices.Clone(ifMatch.GetClauses()),
			&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: entry})}
		resp, err := sendObjectTransaction(ctx, client, &filer_pb.ObjectTransactionRequest{
			RequestId: uuid.NewString(),
			LockKey:   string(target),
			RouteKey:  routeKey,
			Condition: guard,
			Mutations: mutations,
		})
		switch {
		case errors.Is(err, errNoObjectTransaction) && !locked:
			return 0, err
		case errors.Is(err, errNoObjectTransaction) && markerOnly:
			return 0, nil
		case errors.Is(err, errNoObjectTransaction):
			// A filer that predates transactions commits no write off the object
			// write lock either: those writes are transactions too. If-Match was
			// checked under that lock.
			return 0, s3a.deleteUnversionedObjectWithClient(ctx, client, bucket, object, false)
		case err != nil:
			return 0, err
		case resp.ErrorCode == filer_pb.FilerError_PRECONDITION_FAILED:
		case ownerRefusedNonEmpty(resp):
			if entry == nil || !entry.IsDirectoryKeyObject() {
				// A plain directory: the key holds nothing to remove.
				return 0, nil
			}
			demoted := proto.Clone(entry).(*filer_pb.Entry)
			demoted.ClearDirectoryKeyObject()
			updated, updateErr := filer_pb.UpdateEntryWithResponse(ctx, client, &filer_pb.UpdateEntryRequest{Directory: dir, Entry: demoted, Condition: guard})
			switch status.Code(updateErr) {
			case codes.OK:
				return updated.GetLogTsNs(), nil
			case codes.NotFound:
				return 0, nil
			case codes.FailedPrecondition:
			default:
				return 0, updateErr
			}
		case resp.Error != "":
			return 0, errors.New(resp.Error)
		default:
			return resp.LogTsNs, nil
		}
		// The entry changed after it was read; the next read decides again.
		if attempt >= directoryMarkerRemoveAttempts {
			if !locked {
				return 0, errDirectoryMarkerChanged
			}
			if err := pauseForBusyKey(ctx, attempt, giveUpAt); err != nil {
				return 0, err
			}
		}
		previous = entry
	}
}

// pauseForBusyKey waits before another attempt at a key that keeps changing, or
// answers errDirectoryMarkerChanged once giveUpAt or the request's budget is up.
func pauseForBusyKey(ctx context.Context, attempt int, giveUpAt time.Time) error {
	pause, goOn := time.Duration(min(attempt, 50))*time.Millisecond, time.Now().Before(giveUpAt)
	if budget := filerRetryBudgetFrom(ctx); goOn && budget != nil {
		pause, goOn = budget.takeFrom(&budget.busyKeys, pause) // the keys of one request share it
	}
	if !goOn {
		return errDirectoryMarkerChanged
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(pause):
		return nil
	}
}

// deleteConditionNames tells whether entry has an ETag that ifMatch, a condition
// of buildDeleteCondition, asks for.
func (s3a *S3ApiServer) deleteConditionNames(ifMatch *filer_pb.WriteCondition, entry *filer_pb.Entry) bool {
	for _, c := range ifMatch.GetClauses() {
		if c.Kind == filer_pb.WriteCondition_IF_ETAG_MATCH && !s3a.etagMatches(strings.Join(c.Etags, ","), s3a.getObjectETag(entry), c.AllowWeak) {
			return false
		}
	}
	return true
}

// deleteObjectKeyOnOwner runs deleteObjectKey where the key's writes commit: on
// owner, its write owner, or with none on batch, the client a caller already
// holds for several keys, or else on the default filer.
func (s3a *S3ApiServer) deleteObjectKeyOnOwner(ctx context.Context, owner pb.ServerAddress, batch filer_pb.SeaweedFilerClient, bucket, object string, ifMatch *filer_pb.WriteCondition, locked bool) (int64, error) {
	routeKey := ""
	if owner != "" {
		routeKey = s3a.objectRouteKey(bucket, object)
	}
	var logTsNs int64
	var answer error
	run := func(client filer_pb.SeaweedFilerClient) error {
		var err error
		if logTsNs, err = s3a.deleteObjectKey(ctx, client, routeKey, bucket, object, ifMatch, locked); errors.Is(err, errObjectPrecondition) || errors.Is(err, errDirectoryMarkerChanged) {
			// The filer's answer about the key, not a failure of the filer.
			answer, err = err, nil
		}
		return err
	}
	var err error
	if owner == "" && batch != nil {
		err = run(batch)
	} else {
		err = s3a.withWriteOwnerFilerClient(owner, run)
	}
	if err != nil {
		return 0, err
	}
	return logTsNs, answer
}

// sendObjectTransaction sends req on client, and sends it again after a transient
// failure, as the delete it replaces retried. The request keeps its id, so a filer
// that applied it before its reply was lost answers with the recorded outcome
// rather than applying it again. A filer without ObjectTransaction answers
// errNoObjectTransaction, at once.
func sendObjectTransaction(ctx context.Context, client filer_pb.SeaweedFilerClient, req *filer_pb.ObjectTransactionRequest) (*filer_pb.ObjectTransactionResponse, error) {
	var resp *filer_pb.ObjectTransactionResponse
	unimplemented := false
	err := retryFilerOp(ctx, "transaction on "+req.LockKey, func() error {
		var callErr error
		resp, callErr = client.ObjectTransaction(ctx, req)
		if unimplemented = status.Code(callErr) == codes.Unimplemented; unimplemented {
			return nil
		}
		return callErr
	})
	if unimplemented {
		return nil, errNoObjectTransaction
	}
	return resp, err
}

// checkDirectoryMarker reports whether entry is a "<dir>/" marker the delete may
// remove, and otherwise the code the delete answers with.
func (s3a *S3ApiServer) checkDirectoryMarker(r *http.Request, entry *filer_pb.Entry, bucket, object string, governanceBypassAllowed bool) (bool, s3err.ErrorCode) {
	switch {
	case s3a.isVersionFileKey(strings.TrimSuffix(strings.TrimPrefix(object, "/"), "/"), entry.Extended):
		return false, s3err.ErrAccessDenied
	case !isDirectoryMarkerEntry(entry):
		// The object "dir", or a file promoted to a directory: "dir/" does not name its data.
		glog.V(2).Infof("deleteDirectoryMarker: %s/%s holds uploaded data, leaving it alone", bucket, object)
		return false, s3err.ErrNone
	}

	// The key is deleted the unversioned way, but Object Lock still covers it: the
	// gateway lists it as an object and serves retention set on it. The lock that
	// matters is the one on this entry, since that is what is removed -- looking the
	// key up instead would answer with a version once the key has a history.
	if err := s3a.enforceObjectLockOnEntry(r, entry, bucket, object, "", governanceBypassAllowed); err != nil {
		glog.V(2).Infof("deleteDirectoryMarker: %s/%s is locked: %v", bucket, object, err)
		return false, s3err.ErrAccessDenied
	}
	return true, s3err.ErrNone
}

// checkDirectoryMarkerWrite decides, under the key's write lock, whether the
// marker "<dir>/" may be written over the entry at dir/name. The write replaces
// that entry, which may also hold the object "dir" (see isDirectoryMarkerEntry).
// Replacing it would delete that object, so the marker is refused there as it is
// over a plain file "dir". A lock recorded on the entry itself stands in the way
// too -- not the latest version, which a versioned write of the key may add to.
func (s3a *S3ApiServer) checkDirectoryMarkerWrite(r *http.Request, bucket, object, dir, name string, objectLockEnabled bool) s3err.ErrorCode {
	// The create commits on the key's write owner (it carries a condition), so
	// the check reads there too.
	existing, err := s3a.getObjectScopedEntryRoutedByKey(bucket, strings.TrimSuffix(object, "/"), dir, name)
	switch {
	case errors.Is(err, filer_pb.ErrNotFound):
	case err != nil:
		glog.Errorf("checkDirectoryMarkerWrite: cannot read %s/%s: %v", bucket, object, err)
		return s3err.ErrInternalError
	case !isDirectoryMarkerEntry(existing):
		return s3err.ErrExistingObjectIsFile
	case isReservedDirectoryName(name):
		return s3err.ErrExistingObjectIsDirectory
	}
	if !objectLockEnabled {
		return s3err.ErrNone
	}
	// A legal hold is written through the default filer, which may not have
	// passed it on to the owner yet, so the lock is checked on the entry there, as
	// it was before the create moved to the owner. The create's condition checks
	// the owner's entry when it commits.
	local, err := s3a.getEntry(dir, name)
	switch {
	case errors.Is(err, filer_pb.ErrNotFound):
		return s3err.ErrNone
	case err != nil:
		glog.Errorf("checkDirectoryMarkerWrite: cannot read %s/%s: %v", bucket, object, err)
		return s3err.ErrInternalError
	}
	if lockErr := s3a.enforceObjectLockOnEntry(r, local, bucket, object, "", s3a.evaluateGovernanceBypassRequest(r, bucket, object)); lockErr != nil {
		glog.V(2).Infof("checkDirectoryMarkerWrite: %s/%s is locked: %v", bucket, object, lockErr)
		return s3err.ErrAccessDenied
	}
	return s3err.ErrNone
}

// directoryMarkerCondition is what a marker's create commits under on the owner:
// the entry still holds no object data, with no prefix-object mark and no chunks
// (the parts of isDirectoryMarkerEntry a write can add after the check), and in a
// bucket with object lock no legal hold or retention the request cannot bypass.
// So an object or a lock that reaches the entry after the check fails the create
// rather than being replaced. An absent entry passes. Data kept only remotely has
// no clause, and is caught by the check alone; neither tells an unmarked entry
// holding inline content from a marker with a body, which DELETE of "dir/"
// removes the same way.
func (s3a *S3ApiServer) directoryMarkerCondition(r *http.Request, bucket, object string, objectLockEnabled bool) *filer_pb.WriteCondition {
	cond := directoryMarkerHoldsNoObject()
	if objectLockEnabled {
		cond.Clauses = append(cond.Clauses, wormDeleteCondition(true, s3a.evaluateGovernanceBypassRequest(r, bucket, object)).Clauses...)
	}
	return cond
}

// directoryMarkerHoldsNoObject holds while an entry holds no object data: no
// prefix-object mark and no chunks, the parts of isDirectoryMarkerEntry a write
// can add after a check. An absent entry passes.
func directoryMarkerHoldsNoObject() *filer_pb.WriteCondition {
	return &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
		{Kind: filer_pb.WriteCondition_IF_EXTENDED_NOT_EQUAL, ExtKey: s3_constants.SeaweedFSPrefixObject, ExtValue: "true"},
		{Kind: filer_pb.WriteCondition_IF_CHUNKS_EQUAL},
	}}
}

// writeDirectoryMarker writes the marker of the key object at dir/name, with what fill
// adds to it, and makes it what the key holds, if replace lets it. Callers hold the
// object write lock, which a change of the tags or of a version does not take.
func (s3a *S3ApiServer) writeDirectoryMarker(r *http.Request, replace *replaceCheck, dir, name string, fill func(entry *filer_pb.Entry)) s3err.ErrorCode {
	bucket, object := replace.bucket, replace.object
	var sent []*filer_pb.Entry
	fillSent := func(entry *filer_pb.Entry) {
		fill(entry)
		sent = append(sent, entry)
	}
	var versionsEntry *filer_pb.Entry
	var guard replaceGuard
	var objectLockEnabled bool
	var err error
	twoSteps, stored := false, false
	attempts := directoryMarkerRemoveAttempts
	if replace.policyReq != nil {
		attempts = replaceAttempts
	}
	for range attempts {
		// An attempt whose answer was lost can have stored the marker, lock and all.
		if !stored {
			var code s3err.ErrorCode
			if guard, objectLockEnabled, code = s3a.mayReplaceMarker(replace); code != s3err.ErrNone {
				return code
			}
			if code = s3a.checkDirectoryMarkerWrite(r, bucket, object, dir, name, objectLockEnabled); code != s3err.ErrNone {
				return code
			}
		}
		cond := bothHold(s3a.directoryMarkerCondition(r, bucket, object, objectLockEnabled), guard.replaced)
		if versionsEntry, err = s3a.directoryKeyVersions(bucket, object); err != nil {
			glog.Errorf("writeDirectoryMarker: read versions of %s/%s: %v", bucket, object, err)
			return s3err.ErrInternalError
		}
		if twoSteps = !hasLatestVersionPointer(versionsEntry) && guard.current == nil; !twoSteps {
			now := time.Now().Unix()
			marker := &filer_pb.Entry{
				Name:        name,
				IsDirectory: true,
				Attributes: &filer_pb.FuseAttributes{
					Mtime:    now,
					Crtime:   now,
					FileMode: uint32(0777 | os.ModeDir),
					Uid:      filer_pb.OS_UID,
					Gid:      filer_pb.OS_GID,
				},
			}
			fillSent(marker)
			if _, err = s3a.putDirectoryMarkerOver(context.WithoutCancel(r.Context()), bucket, object, marker, cond, versionsEntry, guard); err == nil {
				return s3err.ErrNone
			}
			twoSteps = errors.Is(err, errNoObjectTransaction)
		}
		if twoSteps {
			err = s3a.mkdirIf(context.WithoutCancel(r.Context()), dir, name, cond, fillSent)
		}
		changed := errors.Is(err, errDirectoryMarkerChanged) || guard.replaced != nil && errors.Is(err, filer_pb.ErrPreconditionFailed)
		if !changed && (twoSteps || !filerAnswerLost(err)) {
			break
		}
		// Whether this attempt stored its marker is settled before the next one reads
		// the pointer, which can be the one of a newer version by then. A filer that
		// restarted finds the folder changed by the transaction it is sent again.
		current, readErr := s3a.getObjectScopedEntryRoutedByKey(bucket, strings.TrimSuffix(object, "/"), dir, name)
		stored = readErr == nil && isSentDirectoryMarker(current, sent)
		if stored && guard.isSet() {
			if versionsEntry, err = s3a.directoryKeyVersions(bucket, object); err != nil {
				glog.Errorf("writeDirectoryMarker: read versions of %s/%s: %v", bucket, object, err)
				return s3err.ErrInternalError
			}
			if !hasLatestVersionPointer(versionsEntry) {
				return s3err.ErrNone
			}
			// An equal marker can be from before. The version over it is decided on first.
			stored, err = false, errReplacedEntryChanged
			continue
		}
		if last := sent[len(sent)-1]; stored && current.GetAttributes().GetMtime() == last.Attributes.Mtime && isSentDirectoryMarker(current, []*filer_pb.Entry{last}) {
			err = nil
			break
		}
		if readErr != nil && !errors.Is(readErr, filer_pb.ErrNotFound) {
			break
		}
		if changed && guard.isSet() {
			err = errReplacedEntryChanged
		}
	}
	if errors.Is(err, errReplacedEntryChanged) {
		return s3err.ErrServiceUnavailable
	}
	if err != nil {
		if code := s3a.directoryMarkerWriteError(r, err, bucket, object, dir, name, objectLockEnabled, sent); code != s3err.ErrNone {
			return code
		}
		if guard.isSet() {
			return s3err.ErrServiceUnavailable
		}
	}
	if twoSteps {
		// A version can have been stored between the read and the marker.
		if versionsEntry, err = s3a.directoryKeyVersions(bucket, object); err != nil {
			glog.Errorf("writeDirectoryMarker: marker %s/%s is stored, but its versions cannot be read: %v", bucket, object, err)
			return s3err.ErrInternalError
		}
	}
	if err = s3a.makeDirectoryMarkerCurrentOver(context.WithoutCancel(r.Context()), bucket, object, versionsEntry); err != nil {
		glog.Errorf("writeDirectoryMarker: marker %s/%s is stored, but an older version still counts as the latest: %v", bucket, object, err)
		return s3err.ErrInternalError
	}
	return s3err.ErrNone
}

// directoryMarkerWriteError maps a failed marker create to its S3 error. A failed
// condition means the entry came to hold an object or, with object lock, a lock.
// The lock may be the marker's own: a create whose reply was lost is sent again,
// and the replay meets the marker an attempt in sent stored. Otherwise running
// the check again tells which; a lock it cannot see is the owner's.
func (s3a *S3ApiServer) directoryMarkerWriteError(r *http.Request, err error, bucket, object, dir, name string, objectLockEnabled bool, sent []*filer_pb.Entry) s3err.ErrorCode {
	if !errors.Is(err, filer_pb.ErrPreconditionFailed) {
		return filerErrorToS3Error(err)
	}
	if !objectLockEnabled {
		return s3err.ErrExistingObjectIsFile
	}
	stored, readErr := s3a.getObjectScopedEntryRoutedByKey(bucket, strings.TrimSuffix(object, "/"), dir, name)
	switch {
	case readErr == nil && isSentDirectoryMarker(stored, sent):
		return s3err.ErrNone
	case readErr != nil && !errors.Is(readErr, filer_pb.ErrNotFound):
		glog.Errorf("directoryMarkerWriteError: cannot read %s/%s: %v", bucket, object, readErr)
		return s3err.ErrInternalError
	}
	if code := s3a.checkDirectoryMarkerWrite(r, bucket, object, dir, name, objectLockEnabled); code != s3err.ErrNone {
		return code
	}
	return s3err.ErrAccessDenied
}

// isSentDirectoryMarker reports whether stored is the marker one of the creates
// in sent wrote, with the same body and metadata.
func isSentDirectoryMarker(stored *filer_pb.Entry, sent []*filer_pb.Entry) bool {
	if !isDirectoryMarkerEntry(stored) {
		return false
	}
	for _, entry := range sent {
		if bytes.Equal(stored.Content, entry.Content) && stored.GetAttributes().GetMime() == entry.GetAttributes().GetMime() &&
			maps.EqualFunc(stored.Extended, entry.Extended, bytes.Equal) {
			return true
		}
	}
	return false
}
