package filersink

import (
	"bytes"
	"context"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/sink"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_objectlock"
)

func (c *moveCluster) ListEntries(req *filer_pb.ListEntriesRequest, stream grpc.ServerStreamingServer[filer_pb.ListEntriesResponse]) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for p, entry := range c.entries {
		if path.Dir(p) == req.Directory && req.StartFromFileName == "" {
			if err := stream.Send(&filer_pb.ListEntriesResponse{Entry: entry}); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *moveCluster) DeleteEntry(_ context.Context, req *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	c.mu.Lock()
	onDelete := c.onDelete
	c.onDelete = nil
	c.deletes = append(c.deletes, req)
	c.mu.Unlock()
	if onDelete != nil {
		onDelete()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	deleted := req.Directory + "/" + req.Name
	entry := c.entries[deleted]
	if entry == nil {
		return &filer_pb.DeleteEntryResponse{Error: filer_pb.ErrNotFound.Error()}, nil
	}
	for key, value := range req.ExpectedExtended {
		if !bytes.Equal(entry.Extended[key], value) {
			return nil, status.Error(codes.FailedPrecondition, "extended attribute changed")
		}
	}
	for p, held := range c.entries {
		if req.RefuseObjectLocked && (p == deleted || strings.HasPrefix(p, deleted+"/")) && s3_objectlock.EntryHasActiveLock(held, time.Now()) {
			return nil, status.Error(codes.FailedPrecondition, "under Object Lock")
		}
	}
	for p := range c.entries {
		if strings.HasPrefix(p, deleted+"/") {
			if !req.IsRecursive {
				return &filer_pb.DeleteEntryResponse{Error: filer.MsgFailDelNonEmptyFolder + ": " + deleted}, nil
			}
			delete(c.entries, p)
		}
	}
	delete(c.entries, deleted)
	return &filer_pb.DeleteEntryResponse{}, nil
}

func entryAt(name string, isDirectory bool, mtime int64, extended ...string) *filer_pb.Entry {
	entry := &filer_pb.Entry{Name: name, IsDirectory: isDirectory, Attributes: &filer_pb.FuseAttributes{Mtime: mtime}, Extended: map[string][]byte{}}
	for i := 0; i < len(extended); i += 2 {
		entry.Extended[extended[i]] = []byte(extended[i+1])
	}
	return entry
}

func TestDeleteKeepsWhatOnlyTheTargetHas(t *testing.T) {
	const mode, until, hold, version = s3_constants.ExtObjectLockModeKey, s3_constants.ExtRetentionUntilDateKey, s3_constants.ExtLegalHoldKey, s3_constants.ExtVersionIdKey
	const later = "4070908800" // 2099
	emptied := entryAt("d", true, 1, filer.ExtEmptyFolderDeleteKey, "true")
	emptiedRemote := entryAt("d", true, 1, filer.ExtEmptyFolderDeleteKey, "true", filer.ExtKeepRemoteObjectKey, "true")
	emptiedObject := entryAt("d", true, 1, filer.ExtEmptyFolderDeleteKey, "true", filer.ExtKeepRemoteObjectKey, "folder")
	for _, test := range []struct {
		name     string
		deleted  *filer_pb.Entry // on the source
		existing *filer_pb.Entry // on the target, nil for nothing
		child    *filer_pb.Entry // in it
		unlocked bool            // the bucket has no Object Lock
		kept     bool
	}{
		{name: "empty folder", deleted: emptied, existing: entryAt("d", true, 1)},
		{name: "nothing there", deleted: emptied},
		{name: "folder written to", deleted: emptied, existing: entryAt("d", true, 1), child: entryAt("x", false, 2), kept: true},
		{name: "folder written to, no Object Lock", deleted: emptied, existing: entryAt("d", true, 1), child: entryAt("x", false, 2), unlocked: true, kept: true},
		{name: "folder under a remote mount written to", deleted: emptiedRemote, existing: entryAt("d", true, 1), child: entryAt("x", false, 2), kept: true},
		{name: "object under a remote mount, folder written to", deleted: emptiedObject, existing: entryAt("d", true, 1), child: entryAt("x", false, 2), kept: true},
		{name: "object under a remote mount", deleted: emptiedObject, existing: entryAt("d", true, 1)},
		{name: "file that is a folder here", deleted: entryAt("d", false, 1), existing: entryAt("d", true, 1), child: entryAt("x", false, 2), kept: true},
		{name: "folder with its content", deleted: entryAt("d", true, 1), existing: entryAt("d", true, 1), child: entryAt("x", false, 2)},
		{name: "folder with a locked object", deleted: entryAt("d", true, 1), existing: entryAt("d", true, 1), child: entryAt("x", false, 2, hold, "ON"), kept: true},
		{name: "folder with a lock, no Object Lock", deleted: entryAt("d", true, 1), existing: entryAt("d", true, 1), child: entryAt("x", false, 2, hold, "ON"), unlocked: true},
		{name: "marker locked here", deleted: emptied, existing: entryAt("d", true, 2, mode, "COMPLIANCE", until, later), kept: true},
		{name: "marker locked here, no Object Lock", deleted: emptied, existing: entryAt("d", true, 2, mode, "COMPLIANCE", until, later), unlocked: true},
		{name: "folder object, hold ended on the source", deleted: entryAt("d", true, 1, version, "v1", hold, "OFF"), existing: entryAt("d", true, 1, version, "v1", hold, "ON")},
		{name: "another object, locked", deleted: entryAt("d", false, 1, hold, "OFF"), existing: entryAt("d", false, 2, hold, "ON"), kept: true},
		{name: "same version, locked here only", deleted: entryAt("d", false, 1, version, "v1"), existing: entryAt("d", false, 1, version, "v1", hold, "ON"), kept: true},
		{name: "same version, hold ended on the source", deleted: entryAt("d", false, 1, version, "v1", hold, "OFF"), existing: entryAt("d", false, 1, version, "v1", hold, "ON")},
		{name: "same version, retention shortened on the source", deleted: entryAt("d", false, 1, mode, "GOVERNANCE", until, "5"), existing: entryAt("d", false, 1, mode, "GOVERNANCE", until, later)},
		{name: "retention over", deleted: entryAt("d", false, 1), existing: entryAt("d", false, 2, mode, "COMPLIANCE", until, "5")},
	} {
		t.Run(test.name, func(t *testing.T) {
			target, fs := newMoveCluster(t, nil)
			bucket := entryAt("b", true, 1)
			if !test.unlocked {
				bucket.Extended[s3_constants.ExtObjectLockEnabledKey] = []byte(s3_constants.ObjectLockEnabled)
			}
			target.put("/buckets", bucket)
			if test.existing != nil {
				target.put("/buckets/b", test.existing)
			}
			if test.child != nil {
				target.put("/buckets/b/d", test.child)
			}
			require.NoError(t, sink.DeleteEntryVersion(fs, "/buckets/b/d", test.deleted, 0, true, filer.IsMetadataOnlyDelete(test.deleted), nil))
			require.Equal(t, test.kept, target.at("/buckets/b/d") != nil)
			require.Equal(t, test.kept && test.child != nil, target.at("/buckets/b/d/x") != nil)
		})
	}

	t.Run("bucket that is not there", func(t *testing.T) {
		_, fs := newMoveCluster(t, nil)
		require.NoError(t, fs.DeleteEntryVersion("/buckets/b", entryAt("b", true, 1), 0, true, nil))
		require.NoError(t, fs.DeleteEntryVersion("/buckets/b/d", emptied, 0, true, nil))
	})
}

func TestDeleteMeetsALockSetMeanwhile(t *testing.T) {
	target, fs := newMoveCluster(t, nil)
	target.put("/buckets", entryAt("b", true, 1, s3_constants.ExtObjectLockEnabledKey, s3_constants.ObjectLockEnabled))
	target.put("/buckets/b", entryAt("f", false, 1))
	target.onDelete = func() {
		target.put("/buckets/b", entryAt("f", false, 2, s3_constants.ExtLegalHoldKey, s3_constants.LegalHoldOn))
	}
	require.NoError(t, fs.DeleteEntryVersion("/buckets/b/f", entryAt("f", false, 1), 0, true, nil))
	require.NotNil(t, target.at("/buckets/b/f"))
}

func TestDeleteMeetsAnObjectLockedInTheFolderMeanwhile(t *testing.T) {
	target, fs := newMoveCluster(t, nil)
	target.put("/buckets", entryAt("b", true, 1, s3_constants.ExtObjectLockEnabledKey, s3_constants.ObjectLockEnabled))
	target.put("/buckets/b", entryAt("d", true, 1))
	target.onDelete = func() {
		target.put("/buckets/b/d", entryAt("x", false, 2, s3_constants.ExtLegalHoldKey, s3_constants.LegalHoldOn))
	}
	require.NoError(t, fs.DeleteEntryVersion("/buckets/b/d", entryAt("d", true, 1), 0, true, nil))
	require.NotNil(t, target.at("/buckets/b/d/x"))
}

// A folder that was empty on the source can be an object on the target, with one on
// the remote of a mount there: that one was not deleted on the source.
func TestDeletedFolderKeepsTheRemoteObjectOfTheTarget(t *testing.T) {
	object := entryAt("d", true, 1, filer.ExtEmptyFolderDeleteKey, "true", filer.ExtKeepRemoteObjectKey, "folder")
	object.MarkPrefixObject()
	for _, test := range []struct {
		name    string
		deleted *filer_pb.Entry
		keep    bool
	}{
		{"empty folder", entryAt("d", true, 1, filer.ExtEmptyFolderDeleteKey, "true"), true},
		{"object", object, false},
		{"folder with its content", entryAt("d", true, 1), false},
		{"file", entryAt("d", false, 1), false},
	} {
		t.Run(test.name, func(t *testing.T) {
			target, fs := newMoveCluster(t, nil)
			target.put("/buckets", entryAt("b", true, 1))
			target.put("/buckets/b", entryAt("d", true, 1))
			require.NoError(t, sink.DeleteEntryVersion(fs, "/buckets/b/d", test.deleted, 0, true, filer.IsMetadataOnlyDelete(test.deleted), nil))
			require.Len(t, target.deletes, 1)
			require.Equal(t, test.keep, target.deletes[0].KeepRemoteObject)
		})
	}
}
