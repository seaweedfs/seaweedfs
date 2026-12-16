package command

import (
	"context"
	"crypto/md5"
	"fmt"
	"io"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// objectStore is a remote that keeps what it is given, as an S3 endpoint
// does: the ETag is the content's MD5 and LastModified the time of the write.
// writeBack moves every LastModified forward without touching the content,
// as a gateway with a write-back cache does when the object reaches its
// backing store (rclone serve s3 over Google Drive reports the upload time).
type objectStore struct {
	remote_storage.RemoteStorageClient
	now     int64
	objects map[string]storedObject
	// onWrite runs while an upload is in flight, after the body is read and
	// before the object is visible: the filer moving on meanwhile.
	onWrite func()
}

type storedObject struct {
	body  []byte
	etag  string
	mtime int64
}

func newObjectStore() *objectStore {
	return &objectStore{now: 1786096700, objects: map[string]storedObject{}}
}

func (s *objectStore) entryOf(loc *remote_pb.RemoteStorageLocation, o storedObject) *filer_pb.RemoteEntry {
	return &filer_pb.RemoteEntry{StorageName: loc.Name, RemoteETag: o.etag, RemoteSize: int64(len(o.body)), RemoteMtime: o.mtime}
}

func (s *objectStore) put(path string, body []byte) storedObject {
	s.now++
	o := storedObject{body: body, etag: fmt.Sprintf(`"%x"`, md5.Sum(body)), mtime: s.now}
	s.objects[path] = o
	return o
}

func (s *objectStore) writeBack(by int64) {
	for p, o := range s.objects {
		o.mtime += by
		s.objects[p] = o
	}
	s.now += by
}

func (s *objectStore) WriteFile(loc *remote_pb.RemoteStorageLocation, entry *filer_pb.Entry, reader io.Reader) (*filer_pb.RemoteEntry, error) {
	body, err := io.ReadAll(reader)
	if err != nil {
		return nil, err
	}
	if s.onWrite != nil {
		s.onWrite()
	}
	return s.entryOf(loc, s.put(loc.Path, body)), nil
}

func (s *objectStore) StatFile(loc *remote_pb.RemoteStorageLocation) (*filer_pb.RemoteEntry, error) {
	o, ok := s.objects[loc.Path]
	if !ok {
		return nil, remote_storage.ErrRemoteObjectNotFound
	}
	return s.entryOf(loc, o), nil
}

// UpdateFileMetadata leaves the object as it is, as S3 does when the
// extended attributes did not change.
func (s *objectStore) UpdateFileMetadata(*remote_pb.RemoteStorageLocation, *filer_pb.Entry, *filer_pb.Entry) (*filer_pb.RemoteEntry, error) {
	return nil, nil
}

func (s *objectStore) DeleteFile(loc *remote_pb.RemoteStorageLocation) error {
	delete(s.objects, loc.Path)
	return nil
}

// liveFiler answers lookups from its entries and applies a stamp the way the
// filer does: NotFound once the entry is gone, FailedPrecondition when it no
// longer equals the entry the stamp expects.
type liveFiler struct {
	stubFilerClient
}

func (c *liveFiler) WithFilerClient(_ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return fn(c)
}

func (c *liveFiler) UpdateEntry(_ context.Context, req *filer_pb.UpdateEntryRequest, _ ...grpc.CallOption) (*filer_pb.UpdateEntryResponse, error) {
	key := req.Directory + "/" + req.Entry.GetName()
	current, ok := c.entries[key]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "not found %s: %v", key, filer_pb.ErrNotFound)
	}
	for _, clause := range req.GetCondition().GetClauses() {
		if clause.Kind == filer_pb.WriteCondition_IF_ENTRY_EQUAL && !proto.Equal(clause.ExpectedEntry, current) {
			return nil, status.Errorf(codes.FailedPrecondition, "precondition failed: %s", key)
		}
	}
	c.entries[key] = proto.Clone(req.Entry).(*filer_pb.Entry)
	return &filer_pb.UpdateEntryResponse{}, nil
}

const (
	syncMount = "/buckets/repos"
	syncDir   = "/buckets/repos/app.git/refs/heads"
	lockKey   = "/app.git/refs/heads/main.lock"
)

var syncMountLoc = &remote_pb.RemoteStorageLocation{Name: "drive", Bucket: "repos", Path: "/"}

// newSyncFiler is a filer holding the mount table and the given entries
// of syncDir, by name.
func newSyncFiler(t *testing.T, entries ...*filer_pb.Entry) *liveFiler {
	t.Helper()
	content, err := proto.Marshal(&remote_pb.RemoteStorageMapping{Mappings: map[string]*remote_pb.RemoteStorageLocation{syncMount: syncMountLoc}})
	if err != nil {
		t.Fatal(err)
	}
	c := &liveFiler{stubFilerClient{entries: map[string]*filer_pb.Entry{
		filer.DirectoryEtcRemote + "/" + filer.REMOTE_STORAGE_MOUNT_FILE: {Name: filer.REMOTE_STORAGE_MOUNT_FILE, Content: content},
	}}}
	for _, e := range entries {
		c.set(e)
	}
	return c
}

func (c *liveFiler) set(e *filer_pb.Entry) {
	c.entries[syncDir+"/"+e.Name] = proto.Clone(e).(*filer_pb.Entry)
}

func (c *liveFiler) remove(name string) { delete(c.entries, syncDir+"/"+name) }

func (c *liveFiler) get(name string) *filer_pb.Entry { return c.entries[syncDir+"/"+name] }

func lockEntry(content string, mtime int64) *filer_pb.Entry {
	return &filer_pb.Entry{Name: "main.lock", Content: []byte(content), Attributes: &filer_pb.FuseAttributes{Mtime: mtime, FileSize: uint64(len(content)), FileMode: 0644}}
}

func createEvent(e *filer_pb.Entry) *filer_pb.SubscribeMetadataResponse {
	return &filer_pb.SubscribeMetadataResponse{Directory: syncDir, EventNotification: &filer_pb.EventNotification{NewEntry: e, NewParentPath: syncDir}}
}

func updateEvent(oldEntry, newEntry *filer_pb.Entry) *filer_pb.SubscribeMetadataResponse {
	return &filer_pb.SubscribeMetadataResponse{Directory: syncDir, EventNotification: &filer_pb.EventNotification{OldEntry: oldEntry, NewEntry: newEntry, NewParentPath: syncDir}}
}

func deleteEvent(e *filer_pb.Entry) *filer_pb.SubscribeMetadataResponse {
	return &filer_pb.SubscribeMetadataResponse{Directory: syncDir, EventNotification: &filer_pb.EventNotification{OldEntry: e, DeleteChunks: true}}
}

func resetRecentUploads(t *testing.T) {
	t.Helper()
	recentUploads = newUploadTracker()
	t.Cleanup(func() { recentUploads = newUploadTracker() })
}

// TestFileCreatedAndDeletedQuicklyLeavesNoRemoteCopy: a file under a remote
// mount that is written and deleted within the sync's reach (git's ref and
// HEAD locks live for milliseconds) must leave no object on the remote. A
// copy left there outlives the file for good: once the sync has passed the
// delete, the filer's lazy remote lookup brings the deleted file back, and
// for git a lock that exists again refuses every later push.
func TestFileCreatedAndDeletedQuicklyLeavesNoRemoteCopy(t *testing.T) {
	process := func(t *testing.T, c *liveFiler, remote *objectStore, resp *filer_pb.SubscribeMetadataResponse) {
		t.Helper()
		var err error
		switch {
		case filer_pb.IsCreate(resp):
			err = processCreateEvent(c, c, "", remote, syncMount, syncMountLoc, resp, false, "")
		case filer_pb.IsDelete(resp):
			err = processDeleteEvent(c, remote, syncMount, syncMountLoc, resp)
		default:
			err = processUpdateEvent(c, c, "", remote, syncMount, syncMountLoc, resp)
		}
		if err != nil {
			t.Fatalf("event: %v", err)
		}
	}
	assertNoCopy := func(t *testing.T, remote *objectStore) {
		t.Helper()
		if o, ok := remote.objects[lockKey]; ok {
			t.Errorf("the remote still holds %s (%q): a lazy lookup brings the deleted file back", lockKey, o.body)
		}
	}

	t.Run("rewritten during its upload, then deleted", func(t *testing.T) {
		// git writes the lock, then writes it again (or chmods it) while
		// the first upload is in flight, then unlinks it: the first stamp
		// is refused as stale, the rewrite's event finds the entry gone, and
		// the delete's event carries no stamp
		resetRecentUploads(t)
		v1, v2 := lockEntry("aaaa\n", 1786096669), lockEntry("bbbb\n", 1786096670)
		c, remote := newSyncFiler(t, v1), newObjectStore()
		remote.onWrite = func() { c.set(v2); remote.onWrite = nil }
		process(t, c, remote, createEvent(v1))
		c.remove("main.lock")
		process(t, c, remote, updateEvent(v1, v2))
		process(t, c, remote, deleteEvent(v2))
		assertNoCopy(t, remote)
	})

	t.Run("empty, deleted before its stamp", func(t *testing.T) {
		// maintenance.lock and gc locks are empty: a chmod reaches the
		// upload as never replicated, the entry is gone when the stamp
		// lands, and an entry without data was taken for a remote-only one
		resetRecentUploads(t)
		empty := lockEntry("", 1786096669)
		chmod := proto.Clone(empty).(*filer_pb.Entry)
		chmod.Attributes.FileMode = 0600
		c, remote := newSyncFiler(t, chmod), newObjectStore()
		uploaded := false
		remote.onWrite = func() { uploaded = true; c.remove("main.lock") }
		process(t, c, remote, updateEvent(empty, chmod))
		if !uploaded {
			t.Fatal("precondition: the empty file was not uploaded")
		}
		process(t, c, remote, deleteEvent(chmod))
		assertNoCopy(t, remote)
	})

	t.Run("rewritten under a pending rename's marker, deleted before its stamp", func(t *testing.T) {
		// an unscoped mount rewriting the file keeps the marker of a rename
		// whose copy is pending: the rewrite's data is the content now, and
		// its upload is what the delete removes
		resetRecentUploads(t)
		pending := lockEntry("", 1786096669)
		pending.Extended = map[string][]byte{filer.ExtRemoteRenameSourceKey: []byte(syncDir + "/main.old")}
		pending.RemoteEntry = &filer_pb.RemoteEntry{StorageName: "drive", RemoteETag: `"old"`, RemoteSize: 5, RemoteMtime: 1786096600}
		rewritten := lockEntry("bbbb\n", 1786096670)
		rewritten.Extended = pending.Extended
		rewritten.RemoteEntry = pending.RemoteEntry
		c, remote := newSyncFiler(t, rewritten), newObjectStore()
		uploaded := false
		remote.onWrite = func() { uploaded = true; c.remove("main.lock") }
		process(t, c, remote, updateEvent(pending, rewritten))
		if !uploaded {
			t.Fatal("precondition: the rewrite was not uploaded")
		}
		process(t, c, remote, deleteEvent(rewritten))
		assertNoCopy(t, remote)
	})

	t.Run("deleted after the remote wrote it back", func(t *testing.T) {
		// stamped, then the gateway's write-back reports a later
		// LastModified for the same bytes; the delete comes after that
		resetRecentUploads(t)
		v1 := lockEntry("aaaa\n", 1786096669)
		c, remote := newSyncFiler(t, v1), newObjectStore()
		process(t, c, remote, createEvent(v1))
		stamped := c.get("main.lock")
		if stamped.GetRemoteEntry() == nil {
			t.Fatal("precondition: the upload was not stamped")
		}
		remote.writeBack(7)
		c.remove("main.lock")
		process(t, c, remote, deleteEvent(stamped))
		assertNoCopy(t, remote)
	})

	t.Run("deleted through a filer that had not seen its stamp", func(t *testing.T) {
		// with several filers the stamp reaches the one serving the mount
		// asynchronously, and a delete there within milliseconds logs the
		// entry as it was before the stamp
		resetRecentUploads(t)
		v1 := lockEntry("aaaa\n", 1786096669)
		c, remote := newSyncFiler(t, v1), newObjectStore()
		process(t, c, remote, createEvent(v1))
		if c.get("main.lock").GetRemoteEntry() == nil {
			t.Fatal("precondition: the upload was not stamped")
		}
		c.remove("main.lock")
		process(t, c, remote, deleteEvent(v1))
		assertNoCopy(t, remote)
	})

	t.Run("renamed onto the ref after an unstamped upload", func(t *testing.T) {
		// the rename's old key is deleted outright; nothing is left to
		// remember for it
		resetRecentUploads(t)
		v1, v2 := lockEntry("aaaa\n", 1786096669), lockEntry("bbbb\n", 1786096670)
		c, remote := newSyncFiler(t, v1), newObjectStore()
		remote.onWrite = func() { c.set(v2); remote.onWrite = nil }
		process(t, c, remote, createEvent(v1))
		renamed := proto.Clone(v2).(*filer_pb.Entry)
		renamed.Name = "main"
		c.remove("main.lock")
		c.set(renamed)
		process(t, c, remote, updateEvent(v2, renamed))
		assertNoCopy(t, remote)
		if got := recentUploads.remembered(&remote_pb.RemoteStorageLocation{Name: "drive", Bucket: "repos", Path: lockKey}); got != nil {
			t.Errorf("remembered %v after the key was deleted", got)
		}
	})
}

// TestRememberedUploadKeepsAnObjectWrittenOverIt: the remembered upload is
// the object this process wrote. Anything written over the key since, by
// another writer or a rename's copy, is not it and stays.
func TestRememberedUploadKeepsAnObjectWrittenOverIt(t *testing.T) {
	for _, refused := range []bool{true, false} {
		name := "stamp landed"
		if refused {
			name = "stamp refused"
		}
		t.Run(name, func(t *testing.T) {
			resetRecentUploads(t)
			v1, v2 := lockEntry("aaaa\n", 1786096669), lockEntry("bbbb\n", 1786096670)
			c, remote := newSyncFiler(t, v1), newObjectStore()
			if refused {
				remote.onWrite = func() { c.set(v2); remote.onWrite = nil }
			}
			if err := processCreateEvent(c, c, "", remote, syncMount, syncMountLoc, createEvent(v1), false, ""); err != nil {
				t.Fatal(err)
			}
			c.remove("main.lock")
			remote.put(lockKey, []byte("someone else's\n"))
			if err := processDeleteEvent(c, remote, syncMount, syncMountLoc, deleteEvent(v1)); err != nil {
				t.Fatal(err)
			}
			if got := string(remote.objects[lockKey].body); got != "someone else's\n" {
				t.Errorf("object = %q, want the one written over the upload kept", got)
			}
		})
	}
}

// TestStampReplacesTheRememberedUpload: a later upload to the key, stamped,
// is what the key holds now, and what its delete goes by.
func TestStampReplacesTheRememberedUpload(t *testing.T) {
	resetRecentUploads(t)
	v1, v2 := lockEntry("aaaa\n", 1786096669), lockEntry("bbbb\n", 1786096670)
	c, remote := newSyncFiler(t, v1), newObjectStore()
	remote.onWrite = func() { c.set(v2); remote.onWrite = nil }
	if err := processCreateEvent(c, c, "", remote, syncMount, syncMountLoc, createEvent(v1), false, ""); err != nil {
		t.Fatal(err)
	}
	dest := &remote_pb.RemoteStorageLocation{Name: "drive", Bucket: "repos", Path: lockKey}
	refused := recentUploads.remembered(dest)
	if refused == nil {
		t.Fatal("precondition: the refused stamp was not remembered")
	}
	if err := processUpdateEvent(c, c, "", remote, syncMount, syncMountLoc, updateEvent(v1, v2)); err != nil {
		t.Fatal(err)
	}
	stamp := c.get("main.lock").GetRemoteEntry()
	if stamp == nil {
		t.Fatal("precondition: the rewrite was not stamped")
	}
	got := recentUploads.remembered(dest)
	if got.GetRemoteETag() != stamp.GetRemoteETag() || got.GetRemoteETag() == refused.GetRemoteETag() {
		t.Errorf("remembered ETag %q, want the rewrite's %q", got.GetRemoteETag(), stamp.GetRemoteETag())
	}
}

// TestUploadTrackerKeepsTwoGenerations: at the bound the tracker starts a new
// generation and still answers for the previous one, so the uploads of the
// last moments are never all dropped at once.
func TestUploadTrackerKeepsTwoGenerations(t *testing.T) {
	tr := newUploadTracker()
	loc := func(i int) *remote_pb.RemoteStorageLocation {
		return &remote_pb.RemoteStorageLocation{Name: "drive", Bucket: "repos", Path: fmt.Sprintf("/k%d", i)}
	}
	remember := func(from, to int) {
		for i := from; i < to; i++ {
			tr.remember(loc(i), &filer_pb.RemoteEntry{RemoteETag: fmt.Sprint(i)}, true)
		}
	}
	half := recentUploadsRemembered / 2
	remember(0, half+1) // the last one starts the second generation
	if tr.remembered(loc(0)) == nil || tr.remembered(loc(half)) == nil {
		t.Fatal("a new generation dropped the previous one")
	}
	remember(half+1, 2*half) // fills the second generation
	if tr.remembered(loc(0)) == nil {
		t.Fatal("dropped a record of the previous generation early")
	}
	remember(2*half, 2*half+1) // starts the third
	if got := tr.remembered(loc(0)); got != nil {
		t.Errorf("remembered %v two generations later", got)
	}
	if tr.remembered(loc(half)) == nil || tr.remembered(loc(2*half)) == nil {
		t.Error("dropped the records of the last two generations")
	}
}

// TestRefusedRestampKeepsALandedRecord: a chmod restamps a landed upload, and
// the filer refuses it because the entry changed meanwhile. The entry still
// carries the landed stamp, so an imported stamp restamps as usual, while a
// refused upload of another object still holds an older stamp back.
func TestRefusedRestampKeepsALandedRecord(t *testing.T) {
	tr := newUploadTracker()
	dest := &remote_pb.RemoteStorageLocation{Name: "drive", Bucket: "repos", Path: "/main.lock"}
	landed := &filer_pb.RemoteEntry{RemoteETag: "a", RemoteSize: 5}
	imported := &filer_pb.RemoteEntry{RemoteETag: "b", RemoteSize: 7}
	tr.remember(dest, landed, true)
	tr.remember(dest, landed, false)
	if tr.supersedes(dest, imported) {
		t.Error("a refused restamp of the landed upload holds back the imported stamp")
	}
	tr.remember(dest, &filer_pb.RemoteEntry{RemoteETag: "c", RemoteSize: 5}, false)
	if !tr.supersedes(dest, landed) {
		t.Error("a refused upload of another object lets the older stamp restamp over it")
	}
}

// TestMetadataUpdateKeepsTheUnstampedUpload: a chmod during a rewrite's
// upload refuses the rewrite's stamp, and the chmod's own event carries the
// stamp of the object before the rewrite. Restamping with it neither
// describes the object at the key nor may drop the record its delete needs.
func TestMetadataUpdateKeepsTheUnstampedUpload(t *testing.T) {
	for _, deletedFirst := range []bool{true, false} {
		t.Run(fmt.Sprintf("deleted before the chmod event %v", deletedFirst), func(t *testing.T) {
			resetRecentUploads(t)
			v0 := lockEntry("aaaa\n", 1786096669)
			c, remote := newSyncFiler(t, v0), newObjectStore()
			if err := processCreateEvent(c, c, "", remote, syncMount, syncMountLoc, createEvent(v0), false, ""); err != nil {
				t.Fatal(err)
			}
			stamped := c.get("main.lock")
			if stamped.GetRemoteEntry() == nil {
				t.Fatal("precondition: the first upload was not stamped")
			}
			rewrite := proto.Clone(stamped).(*filer_pb.Entry)
			rewrite.Content = []byte("bbbb\n")
			rewrite.Attributes.Mtime = remote.now + 1
			chmod := proto.Clone(rewrite).(*filer_pb.Entry)
			chmod.Attributes.FileMode = 0600
			c.set(rewrite)
			remote.onWrite = func() { c.set(chmod); remote.onWrite = nil }
			if err := processUpdateEvent(c, c, "", remote, syncMount, syncMountLoc, updateEvent(stamped, rewrite)); err != nil {
				t.Fatal(err)
			}
			if deletedFirst {
				c.remove("main.lock")
			}
			if err := processUpdateEvent(c, c, "", remote, syncMount, syncMountLoc, updateEvent(rewrite, chmod)); err != nil {
				t.Fatal(err)
			}
			if !deletedFirst {
				if got := c.get("main.lock").GetRemoteEntry(); !proto.Equal(got, chmod.GetRemoteEntry()) {
					t.Errorf("entry restamped with %v, which does not describe the unstamped upload", got)
				}
				c.remove("main.lock")
			}
			if err := processDeleteEvent(c, remote, syncMount, syncMountLoc, deleteEvent(chmod)); err != nil {
				t.Fatal(err)
			}
			if o, ok := remote.objects[lockKey]; ok {
				t.Errorf("the remote still holds %s (%q)", lockKey, o.body)
			}
		})
	}
}

// TestDeleteGoesByAnImportedStamp: after this process uploaded and stamped a
// key, another writer replaced the object and remote.meta.sync brought it in.
// The delete's event carries the newer object's stamp, and that object goes
// although the remembered upload no longer describes the key.
func TestDeleteGoesByAnImportedStamp(t *testing.T) {
	resetRecentUploads(t)
	v0 := lockEntry("aaaa\n", 1786096669)
	c, remote := newSyncFiler(t, v0), newObjectStore()
	if err := processCreateEvent(c, c, "", remote, syncMount, syncMountLoc, createEvent(v0), false, ""); err != nil {
		t.Fatal(err)
	}
	stamped := c.get("main.lock")
	if stamped.GetRemoteEntry() == nil || recentUploads.remembered(&remote_pb.RemoteStorageLocation{Name: syncMountLoc.Name, Bucket: syncMountLoc.Bucket, Path: lockKey}) == nil {
		t.Fatal("precondition: the upload was not stamped and remembered")
	}
	replaced := remote.entryOf(syncMountLoc, remote.put(lockKey, []byte("bbbbbb\n")))
	imported := proto.Clone(stamped).(*filer_pb.Entry)
	imported.Content = nil
	imported.RemoteEntry = replaced
	imported.Attributes.Mtime = replaced.RemoteMtime
	imported.Attributes.FileSize = uint64(replaced.RemoteSize)
	c.set(imported)
	if err := processUpdateEvent(c, c, "", remote, syncMount, syncMountLoc, updateEvent(stamped, imported)); err != nil {
		t.Fatal(err)
	}
	c.remove("main.lock")
	if err := processDeleteEvent(c, remote, syncMount, syncMountLoc, deleteEvent(imported)); err != nil {
		t.Fatal(err)
	}
	if o, ok := remote.objects[lockKey]; ok {
		t.Errorf("the remote still holds %s (%q)", lockKey, o.body)
	}
}

// TestMetadataUpdateRestampsAnImportedObject: after this process uploaded and
// stamped a key, another writer replaced the object and remote.meta.sync
// brought it in. A chmod restamps the entry with the imported stamp, as the
// landed upload no longer describes the key.
func TestMetadataUpdateRestampsAnImportedObject(t *testing.T) {
	resetRecentUploads(t)
	v0 := lockEntry("aaaa\n", 1786096669)
	c, remote := newSyncFiler(t, v0), newObjectStore()
	if err := processCreateEvent(c, c, "", remote, syncMount, syncMountLoc, createEvent(v0), false, ""); err != nil {
		t.Fatal(err)
	}
	stamped := c.get("main.lock")
	if stamped.GetRemoteEntry() == nil {
		t.Fatal("precondition: the upload was not stamped")
	}
	imported := proto.Clone(stamped).(*filer_pb.Entry)
	imported.Content = []byte("bbbbbb\n")
	imported.RemoteEntry = remote.entryOf(syncMountLoc, remote.put(lockKey, imported.Content))
	imported.Attributes.Mtime = imported.RemoteEntry.RemoteMtime
	imported.Attributes.FileSize = uint64(len(imported.Content))
	chmod := proto.Clone(imported).(*filer_pb.Entry)
	chmod.Attributes.FileMode = 0600
	c.set(chmod)
	if err := processUpdateEvent(c, c, "", remote, syncMount, syncMountLoc, updateEvent(imported, chmod)); err != nil {
		t.Fatal(err)
	}
	if got := c.get("main.lock").GetRemoteEntry(); got.GetLastLocalSyncTsNs() == chmod.GetRemoteEntry().GetLastLocalSyncTsNs() {
		t.Errorf("the chmod of the imported object was not restamped: %v", got)
	}
}
