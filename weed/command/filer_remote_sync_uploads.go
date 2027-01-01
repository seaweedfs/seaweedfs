package command

import (
	"sync"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"google.golang.org/protobuf/proto"
)

// recentUploadsRemembered bounds the keys remembered at once, over two
// generations: when the current one is full it becomes the previous one, and
// the records of the one before go. A key dropped that way is kept on the
// remote when its delete carries no stamp, as it was before.
const recentUploadsRemembered = 1 << 16

// uploadTracker remembers, per remote key, the object this process last wrote
// there, until the key's delete or rename is done. A delete goes by it,
// because its event cannot be trusted to carry a stamp of that object:
//
//   - The filer refused the upload's stamp because the entry changed while the
//     upload was in flight (a failed IF_ENTRY_EQUAL). The event that changed
//     it usually uploads over the key and stamps it. When the entry is deleted
//     or renamed first (git writes a lock file, then renames or unlinks it
//     within milliseconds), that event uploads nothing, and the delete's event
//     carries no stamp of the object written.
//   - The stamp landed, but the delete went through another filer that had
//     not seen it yet: with several filers, the delete's event can carry the
//     entry as it was before the stamp.
//
// Without a stamp, deleteRemoteFileIfUnchanged cannot tell the object from one
// written over the key since and keeps it, and the copy outlives its entry for
// good. A lazy remote lookup then brings the deleted file back.
//
// The remembered entry describes the object this process wrote, so the delete
// removes it while it is still that object, and keeps anything written over it
// since. Events on one path are serialized, so the record and the events that
// use it are ordered. It lives in memory only: after a restart, a delete goes
// by its event's stamp, as before.
type uploadTracker struct {
	mu       sync.Mutex
	current  map[string]remoteUpload
	previous map[string]remoteUpload
}

// remoteUpload is the object written at a key, and whether the filer took its
// stamp.
type remoteUpload struct {
	written *filer_pb.RemoteEntry
	stamped bool
}

func newUploadTracker() *uploadTracker {
	return &uploadTracker{current: map[string]remoteUpload{}}
}

var recentUploads = newUploadTracker()

func uploadKey(dest *remote_pb.RemoteStorageLocation) string {
	return remote_storage.FormatLocation(dest)
}

// remember records the object this process wrote at dest, and whether its
// stamp landed. A refused restamp of an object whose stamp already landed
// leaves it landed.
func (t *uploadTracker) remember(dest *remote_pb.RemoteStorageLocation, written *filer_pb.RemoteEntry, stamped bool) {
	if t == nil || dest == nil || written == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if u, ok := t.lookup(dest); ok && u.stamped && remote_storage.StillCurrent(u.written, written) {
		stamped = true
	}
	key := uploadKey(dest)
	delete(t.previous, key)
	if _, ok := t.current[key]; !ok && len(t.current) >= recentUploadsRemembered/2 {
		t.previous, t.current = t.current, map[string]remoteUpload{}
	}
	t.current[key] = remoteUpload{written: proto.Clone(written).(*filer_pb.RemoteEntry), stamped: stamped}
}

// forget drops dest's record: the key's delete is done, or the object went
// with a rename.
func (t *uploadTracker) forget(dest *remote_pb.RemoteStorageLocation) {
	if t == nil || dest == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	key := uploadKey(dest)
	delete(t.current, key)
	delete(t.previous, key)
}

// lookup returns dest's record.
//
// Call with t.mu held.
func (t *uploadTracker) lookup(dest *remote_pb.RemoteStorageLocation) (remoteUpload, bool) {
	key := uploadKey(dest)
	if u, ok := t.current[key]; ok {
		return u, true
	}
	u, ok := t.previous[key]
	return u, ok
}

// deleteStamps returns the stamps a delete of dest goes by: the object this
// process last wrote there when it remembers one, since that is what the key
// holds unless something was written over it since, and the event's own stamp,
// which describes a newer object when one replaced it on the remote and
// remote.meta.sync brought it in.
func (t *uploadTracker) deleteStamps(dest *remote_pb.RemoteStorageLocation, eventStamp *filer_pb.RemoteEntry) []*filer_pb.RemoteEntry {
	if t == nil || dest == nil {
		return []*filer_pb.RemoteEntry{eventStamp}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	u, ok := t.lookup(dest)
	if !ok {
		return []*filer_pb.RemoteEntry{eventStamp}
	}
	written := u.written
	if eventStamp == nil || remote_storage.StillCurrent(written, eventStamp) {
		return []*filer_pb.RemoteEntry{written}
	}
	return []*filer_pb.RemoteEntry{written, eventStamp}
}

// supersedes reports whether the object this process last wrote at dest, with
// a stamp the filer refused, is not the one stamp describes: an event still
// carrying the older stamp must not restamp over it, since the key's delete
// needs the record of what it holds. A stamp that landed is on the entry, so a
// different one an event carries is newer (remote.meta.sync brought in another
// object) and restamps as usual.
func (t *uploadTracker) supersedes(dest *remote_pb.RemoteStorageLocation, stamp *filer_pb.RemoteEntry) bool {
	if t == nil || dest == nil {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	u, ok := t.lookup(dest)
	return ok && !u.stamped && !remote_storage.StillCurrent(stamp, u.written)
}

// remembered returns the object this process last wrote at dest, nil when it
// does not remember one.
func (t *uploadTracker) remembered(dest *remote_pb.RemoteStorageLocation) *filer_pb.RemoteEntry {
	t.mu.Lock()
	defer t.mu.Unlock()
	u, _ := t.lookup(dest)
	return u.written
}
