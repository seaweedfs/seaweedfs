package command

import (
	"sync"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"google.golang.org/protobuf/proto"
)

// unstampedUploadsRemembered bounds the keys tracked at once. Each one is an
// upload whose stamp the filer refused and whose key no later event has
// stamped or deleted yet, so the table stays small; at the bound it starts
// over, and a key dropped that way is kept on the remote as it was before.
const unstampedUploadsRemembered = 1 << 16

// unstampedUploadTracker remembers, per remote key, the object an upload
// wrote when the filer refused its stamp because the entry changed while the
// upload was in flight (a failed IF_ENTRY_EQUAL). The event that changed the
// entry usually uploads over the key and stamps it. When it does not, because
// the entry was deleted or renamed before that event ran (git writes a lock
// file, then renames or unlinks it within milliseconds), the delete's event
// carries no stamp of this object: deleteRemoteFileIfUnchanged cannot tell it
// from an object written over the key since and keeps it, and the copy
// outlives its entry for good. A lazy remote lookup then brings the deleted
// file back.
//
// The remembered entry is the stamp that delete needs: it describes the
// object this process wrote, so the delete removes it while it is still that
// object, and keeps anything written over it since. Events on one path are
// serialized, so the record and the events that use it are ordered. The
// record goes when a stamp lands on the key, or the key's delete is done.
// It lives in memory only: after a restart the replayed upload is superseded
// and uploads nothing, and the object is kept as before.
type unstampedUploadTracker struct {
	mu      sync.Mutex
	objects map[string]*filer_pb.RemoteEntry
}

func newUnstampedUploadTracker() *unstampedUploadTracker {
	return &unstampedUploadTracker{objects: map[string]*filer_pb.RemoteEntry{}}
}

var unstampedUploads = newUnstampedUploadTracker()

func unstampedKey(dest *remote_pb.RemoteStorageLocation) string {
	return remote_storage.FormatLocation(dest)
}

// remember records the object an upload wrote at dest whose stamp was refused.
func (t *unstampedUploadTracker) remember(dest *remote_pb.RemoteStorageLocation, written *filer_pb.RemoteEntry) {
	if t == nil || dest == nil || written == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	key := unstampedKey(dest)
	if _, ok := t.objects[key]; !ok && len(t.objects) >= unstampedUploadsRemembered {
		glog.Warningf("%d unstamped uploads remembered, starting over at %s", len(t.objects), key)
		t.objects = map[string]*filer_pb.RemoteEntry{}
	}
	t.objects[key] = proto.Clone(written).(*filer_pb.RemoteEntry)
}

// forget drops dest's record: a stamp landed on the key, or its delete is
// done.
func (t *unstampedUploadTracker) forget(dest *remote_pb.RemoteStorageLocation) {
	if t == nil || dest == nil {
		return
	}
	t.mu.Lock()
	delete(t.objects, unstampedKey(dest))
	t.mu.Unlock()
}

// deleteStamp returns the stamp a delete of dest goes by: the object this
// process last wrote there without a stamp when there is one, since that
// upload replaced whatever the event's older stamp describes, and else the
// event's own stamp.
func (t *unstampedUploadTracker) deleteStamp(dest *remote_pb.RemoteStorageLocation, eventStamp *filer_pb.RemoteEntry) *filer_pb.RemoteEntry {
	if t == nil || dest == nil {
		return eventStamp
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if written, ok := t.objects[unstampedKey(dest)]; ok {
		return written
	}
	return eventStamp
}

// remembered reports dest's record, for tests.
func (t *unstampedUploadTracker) remembered(dest *remote_pb.RemoteStorageLocation) *filer_pb.RemoteEntry {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.objects[unstampedKey(dest)]
}
