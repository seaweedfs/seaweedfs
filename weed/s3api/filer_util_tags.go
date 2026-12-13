package s3api

import (
	"context"
	"errors"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

const (
	S3TAG_PREFIX = s3_constants.AmzObjectTagging + "-"
)

func (s3a *S3ApiServer) getTags(parentDirectoryPath string, entryName string) (tags map[string]string, err error) {

	err = s3a.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {

		resp, err := filer_pb.LookupEntry(context.Background(), client, &filer_pb.LookupDirectoryEntryRequest{
			Directory: parentDirectoryPath,
			Name:      entryName,
		})
		if err != nil {
			return err
		}
		tags = make(map[string]string)
		for k, v := range resp.Entry.Extended {
			if strings.HasPrefix(k, S3TAG_PREFIX) {
				tags[k[len(S3TAG_PREFIX):]] = string(v)
			}
		}
		return nil
	})
	return
}

// errDirectoryKeyHoldsObject answers a tagging request on a "dir/" key whose
// directory entry holds the object "dir" (see isDirectoryMarkerEntry) rather
// than a marker: the entry's tags are that object's, and "dir/" has none there.
var errDirectoryKeyHoldsObject = errors.New("the directory entry holds the object named without the trailing slash")

// checkTaggedEntry reports whether entry, which the key object resolved to, keeps
// that key's tags. A "dir/" key keeps them on its directory marker: a file "dir"
// means the key does not exist, and a directory holding the object "dir" keeps
// none for it. A key without the slash names no object on a bare directory, whose
// tags are the marker's.
func checkTaggedEntry(entry *filer_pb.Entry, object string) error {
	if !strings.HasSuffix(object, "/") {
		if isBareDirectory(entry) {
			return filer_pb.ErrNotFound
		}
		return nil
	}
	switch {
	case !entry.IsDirectory:
		return filer_pb.ErrNotFound
	case !isDirectoryMarkerEntry(entry):
		return errDirectoryKeyHoldsObject
	}
	return nil
}

// tagUpdateCondition is what a tag update of the key object commits under. A
// write of the object "dir" can turn a marker's entry into that object's after
// the read, so the update of a "dir/" key's tags commits only while the entry is
// still a marker; it would otherwise put the marker back over the object.
func tagUpdateCondition(object string) *filer_pb.WriteCondition {
	if !strings.HasSuffix(object, "/") {
		return nil
	}
	return directoryMarkerHoldsNoObject()
}

// tagUpdateAttempts bounds the reads of a "dir/" key's entry for one tag update.
// An update that fails its condition met an entry changed since the read, and
// the next read tells what changed it: the object "dir" stored there, or another
// write to the marker.
const tagUpdateAttempts = 3

// setTags replaces the tags of the key object, kept on the entry
// parentDirectoryPath/entryName, and returns the entry as updated, with the
// filer's stamp of the update. A "dir/" key whose entry holds the object "dir"
// gets errDirectoryKeyHoldsObject, and the entry is left alone.
func (s3a *S3ApiServer) setTags(owner pb.ServerAddress, parentDirectoryPath string, entryName string, object string, tags map[string]string) (entry *filer_pb.Entry, logTsNs int64, err error) {
	return s3a.updateTags(owner, parentDirectoryPath, entryName, object, func(extended map[string][]byte) bool {
		for k := range extended {
			if strings.HasPrefix(k, S3TAG_PREFIX) {
				delete(extended, k)
			}
		}
		for k, v := range tags {
			extended[S3TAG_PREFIX+k] = []byte(v)
		}
		return true
	})
}

// rmTags removes the tags of the key object, kept on the entry
// parentDirectoryPath/entryName, and returns the entry as updated, with the
// filer's stamp of the update; entry is nil when there were no tags to remove,
// which is also the case of a "dir/" key whose entry holds the object "dir".
func (s3a *S3ApiServer) rmTags(owner pb.ServerAddress, parentDirectoryPath string, entryName string, object string) (entry *filer_pb.Entry, logTsNs int64, err error) {
	entry, logTsNs, err = s3a.updateTags(owner, parentDirectoryPath, entryName, object, func(extended map[string][]byte) bool {
		removed := false
		for k := range extended {
			if strings.HasPrefix(k, S3TAG_PREFIX) {
				delete(extended, k)
				removed = true
			}
		}
		return removed
	})
	if errors.Is(err, errDirectoryKeyHoldsObject) {
		return nil, 0, nil
	}
	return entry, logTsNs, err
}

// updateTags applies change to the extended attributes of the entry
// parentDirectoryPath/entryName, once checkTaggedEntry finds that it keeps the
// tags of the key object, and writes the entry back unless change reports
// nothing to do. It returns the entry as updated, with the filer's stamp of the
// update, or nil when nothing was written.
func (s3a *S3ApiServer) updateTags(owner pb.ServerAddress, parentDirectoryPath, entryName, object string, change func(extended map[string][]byte) bool) (entry *filer_pb.Entry, logTsNs int64, err error) {
	condition := tagUpdateCondition(object)
	err = s3a.withWriteOwnerFilerClient(owner, func(client filer_pb.SeaweedFilerClient) error {
		for attempt := 1; ; attempt++ {
			resp, err := filer_pb.LookupEntry(context.Background(), client, &filer_pb.LookupDirectoryEntryRequest{
				Directory: parentDirectoryPath,
				Name:      entryName,
			})
			if err != nil {
				return err
			}
			if err := checkTaggedEntry(resp.Entry, object); err != nil {
				return err
			}
			if resp.Entry.Extended == nil {
				resp.Entry.Extended = make(map[string][]byte)
			}
			if !change(resp.Entry.Extended) {
				return nil
			}

			updated, err := filer_pb.UpdateEntryWithResponse(context.Background(), client, &filer_pb.UpdateEntryRequest{
				Directory:          parentDirectoryPath,
				Entry:              resp.Entry,
				IsFromOtherCluster: false,
				Signatures:         nil,
				Condition:          condition,
			})
			if condition != nil && status.Code(err) == codes.FailedPrecondition && attempt < tagUpdateAttempts {
				continue
			}
			if err != nil {
				return err
			}
			entry, logTsNs = resp.Entry, updated.GetLogTsNs()
			return nil
		}
	})
	return entry, logTsNs, err
}
