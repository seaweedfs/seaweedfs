package s3api

import (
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
// A version file under the object's .versions directory is written once, and
// nothing replaces its data in place, so its update stays unconditioned, on
// the object's owner, as before. A condition would be evaluated by the filer the
// version file's own path routes to, which need not have the version yet.
func (s3a *S3ApiServer) updateObjectEntry(owner pb.ServerAddress, dir, name string, change func(entry *filer_pb.Entry) (bool, error)) (entry *filer_pb.Entry, logTsNs int64, err error) {
	versionFile := strings.HasSuffix(dir, s3_constants.VersionsFolder)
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
			var condition *filer_pb.WriteCondition
			if !versionFile {
				condition = &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{
					Kind:          filer_pb.WriteCondition_IF_ENTRY_EQUAL,
					ExpectedEntry: proto.Clone(resp.Entry).(*filer_pb.Entry),
				}}}
			}
			if write, err := change(resp.Entry); err != nil || !write {
				return err
			}
			updated, err := filer_pb.UpdateEntryWithResponse(context.Background(), client, &filer_pb.UpdateEntryRequest{
				Directory: dir,
				Entry:     resp.Entry,
				Condition: condition,
			})
			switch status.Code(err) {
			case codes.OK:
				entry, logTsNs = resp.Entry, updated.GetLogTsNs()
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
