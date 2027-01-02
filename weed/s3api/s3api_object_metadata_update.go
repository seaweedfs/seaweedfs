package s3api

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// An object's tags, ACL, retention and legal hold are changed in place: its entry
// is read, changed and written back whole. A write of the entry between the read
// and the write-back was undone by it. A PUT of the object lost its data: the
// write-back pointed the key at the old chunks, which the PUT had queued for
// deletion, and the filer deleted the PUT's chunks as garbage of the update. An
// update of the object's other metadata, such as its retention, was dropped. So
// the write-back commits only while the stored entry is the one read, and is made
// again on a newer one.

// objectUpdateAttempts bounds the reads one in-place update makes of an entry
// that keeps being written.
const objectUpdateAttempts = 3

// errObjectWrittenDuringUpdate answers an in-place update whose every attempt met
// the entry written again after its read.
var errObjectWrittenDuringUpdate = errors.New("the object was written while its entry was being updated")

// s3ErrorCode refuses an in-place update with an S3 error, as a check made on
// the entry read does.
type s3ErrorCode s3err.ErrorCode

func (c s3ErrorCode) Error() string {
	return s3err.GetAPIError(s3err.ErrorCode(c)).Code
}

// nullVersionGone refuses an entry an update of a null version reads that no
// longer holds that version: deleting a null version other keys are nested
// under leaves its directory behind.
func nullVersionGone(entry *filer_pb.Entry, object string) error {
	if isNullVersionObject(entry, object) {
		return nil
	}
	return filer_pb.ErrNotFound
}

// refusal is the error a check on the entry an update reads refuses it with,
// for the S3 error code the check answers; nil for ErrNone.
func refusal(code s3err.ErrorCode) error {
	if code == s3err.ErrNone {
		return nil
	}
	return s3ErrorCode(code)
}

// updateObjectEntry changes the entry dir/name in place on owner, the filer the
// object's writes route to. The update commits only while the stored entry is
// still the one read (IF_ENTRY_EQUAL, as the metadata-only self-copy commits);
// otherwise the entry is read again and change runs again on it, so every check
// that depends on the entry belongs in change. change reports whether there is
// anything to write. It returns the entry as written with the filer's stamp of
// the update, or nil when there was nothing to write; an entry gone, or a delete
// marker, is filer_pb.ErrNotFound.
//
// A version file under the object's .versions directory (versionFile, as the
// caller resolved it) is updated under the same condition by patchVersionFile. A
// conditioned UpdateEntry goes to the filer the version file's own path routes
// to, which need not have the version yet.
func (s3a *S3ApiServer) updateObjectEntry(owner pb.ServerAddress, dir, name string, versionFile bool, change func(entry *filer_pb.Entry) (bool, error)) (entry *filer_pb.Entry, logTsNs int64, err error) {
	err = s3a.withWriteOwnerFilerClient(owner, func(client filer_pb.SeaweedFilerClient) error {
		for attempt := 1; ; attempt++ {
			resp, err := filer_pb.LookupEntry(context.Background(), client, &filer_pb.LookupDirectoryEntryRequest{
				Directory: dir,
				Name:      name,
			})
			if err != nil {
				return err
			}
			if isDeleteMarkerEntry(resp.Entry) {
				return filer_pb.ErrNotFound
			}
			read := proto.Clone(resp.Entry).(*filer_pb.Entry)
			if write, err := change(resp.Entry); err != nil || !write {
				return err
			}
			var stamp int64
			if versionFile {
				stamp, err = s3a.patchVersionFile(owner, entryUnchanged(read), extendedPatch(dir, read, resp.Entry))
			}
			// A filer that predates transactions takes an UpdateEntry.
			if !versionFile || status.Code(err) == codes.Unimplemented {
				var updated *filer_pb.UpdateEntryResponse
				updated, err = filer_pb.UpdateEntryWithResponse(context.Background(), client, &filer_pb.UpdateEntryRequest{
					Directory: dir,
					Entry:     resp.Entry,
					Condition: entryUnchanged(read),
				})
				stamp = updated.GetLogTsNs()
			}
			switch status.Code(err) {
			case codes.OK:
				entry, logTsNs = resp.Entry, stamp
				return nil
			case codes.FailedPrecondition:
				// A refusal the filer names, such as a lock's, is not a change of the entry.
				if named := filer_pb.FilerErrorFromStatus(err); named != err {
					return named
				}
				// A transactional store answers another write during the update the
				// same way as a failed condition; the next read tells. The wait lets a
				// burst of writes, such as a mount saving a directory's times, pass.
				if attempt < objectUpdateAttempts {
					time.Sleep(time.Duration(attempt) * 10 * time.Millisecond)
					continue
				}
				return errObjectWrittenDuringUpdate
			case codes.NotFound:
				return filer_pb.ErrNotFound
			}
			return err
		}
	})
	return entry, logTsNs, err
}

func entryUnchanged(read *filer_pb.Entry) *filer_pb.WriteCondition {
	return &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{
		Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: read,
	}}}
}

// patchVersionFile applies patch to a version file in a transaction on the filer
// that owns the object, while condition, if any, holds on the file. Otherwise the
// error is FailedPrecondition. Without an owner it is sent to the current filer,
// which forwards it. It returns the filer's stamp of the update.
func (s3a *S3ApiServer) patchVersionFile(owner pb.ServerAddress, condition *filer_pb.WriteCondition, patch *filer_pb.ObjectMutation) (logTsNs int64, err error) {
	return patchAnswer(s3a.objectTxnOnFiler(context.Background(), owner, &filer_pb.ObjectTransactionRequest{
		LockKey: patch.Directory + "/" + patch.Name,
		// as objectRouteKey, which the owner comes from: the versions of "dir/" are in "dir/.versions"
		RouteKey:  objectWriteRouteKeyPrefix + strings.TrimSuffix(strings.TrimSuffix(patch.Directory, s3_constants.VersionsFolder), "/"),
		Condition: condition,
		Mutations: []*filer_pb.ObjectMutation{patch},
	}))
}

// extendedPatch is the PATCH_EXTENDED of changed in dir that brings its extended
// attributes and WORM stamp from those of read to its own.
func extendedPatch(dir string, read, changed *filer_pb.Entry) *filer_pb.ObjectMutation {
	patch := &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_PATCH_EXTENDED, Directory: dir, Name: changed.Name, SetExtended: map[string][]byte{}}
	for k, v := range changed.Extended {
		if old, found := read.Extended[k]; !found || !bytes.Equal(old, v) {
			patch.SetExtended[k] = v
		}
	}
	for k := range read.Extended {
		if _, found := changed.Extended[k]; !found {
			patch.DeleteExtended = append(patch.DeleteExtended, k)
		}
	}
	if changed.WormEnforcedAtTsNs != read.WormEnforcedAtTsNs {
		patch.WormEnforcedAtTsNs = changed.WormEnforcedAtTsNs
	}
	return patch
}

// patchAnswer is the filer's stamp of a patch transaction, or why it failed: a
// failed condition as FailedPrecondition.
func patchAnswer(resp *filer_pb.ObjectTransactionResponse, err error) (int64, error) {
	switch {
	case err != nil:
		return 0, err
	case resp.ErrorCode == filer_pb.FilerError_PRECONDITION_FAILED:
		return 0, status.Error(codes.FailedPrecondition, resp.Error)
	case resp.Error != "":
		return 0, transactionError(resp)
	}
	return resp.LogTsNs, nil
}
