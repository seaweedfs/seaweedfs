package s3api

import (
	"context"
	"errors"
	"strings"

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

// setTags replaces the tags kept on the entry parentDirectoryPath/entryName and
// returns the entry as updated, with the filer's stamp of the update. check, run
// on every entry the update reads (see updateObjectEntry), refuses an entry: a
// "dir/" key whose entry holds the object "dir" gets errDirectoryKeyHoldsObject
// from checkTaggedEntry, and the entry is left alone.
func (s3a *S3ApiServer) setTags(owner pb.ServerAddress, parentDirectoryPath string, entryName string, tags map[string]string, versionFile bool, check func(entry *filer_pb.Entry) error) (entry *filer_pb.Entry, logTsNs int64, err error) {
	return s3a.updateTags(owner, parentDirectoryPath, entryName, versionFile, check, func(extended map[string][]byte) bool {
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

// rmTags removes the tags kept on the entry parentDirectoryPath/entryName, once
// check accepts it, and returns the entry as updated, with the filer's stamp of
// the update; entry is nil when there were no tags to remove, which is also the
// case of a "dir/" key whose entry holds the object "dir".
func (s3a *S3ApiServer) rmTags(owner pb.ServerAddress, parentDirectoryPath string, entryName string, versionFile bool, check func(entry *filer_pb.Entry) error) (entry *filer_pb.Entry, logTsNs int64, err error) {
	entry, logTsNs, err = s3a.updateTags(owner, parentDirectoryPath, entryName, versionFile, check, func(extended map[string][]byte) bool {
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
// parentDirectoryPath/entryName, once check accepts the entry, and writes the
// entry back unless change reports nothing to do (see updateObjectEntry). It
// returns the entry as updated, with the filer's stamp of the update, or nil when
// nothing was written.
func (s3a *S3ApiServer) updateTags(owner pb.ServerAddress, parentDirectoryPath, entryName string, versionFile bool, check func(entry *filer_pb.Entry) error, change func(extended map[string][]byte) bool) (*filer_pb.Entry, int64, error) {
	return s3a.updateObjectEntry(owner, parentDirectoryPath, entryName, versionFile, func(entry *filer_pb.Entry) (bool, error) {
		if err := check(entry); err != nil {
			return false, err
		}
		if entry.Extended == nil {
			entry.Extended = make(map[string][]byte)
		}
		return change(entry.Extended), nil
	})
}
