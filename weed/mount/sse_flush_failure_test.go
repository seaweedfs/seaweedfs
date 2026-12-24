package mount

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"net/http"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
)

func TestCSISSEFlushRecovery(t *testing.T) {
	for _, scenario := range []string{"throttle", "denied", "lost reply", "dropped reply", "refresh", "stale", "shutdown", "failed middle write"} {
		t.Run(scenario, func(t *testing.T) {
			w, f, g, fh, in := newSSEHandle(t)
			w.option.Quota = 4
			path := fh.FullPath()
			before := f.stored(path)
			g.postCalls.Store(0)
			sync := func() fuse.Status { return w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}) }
			fail := func(status int) { g.mu.Lock(); g.failPUT = status; g.mu.Unlock() }
			if _, st := w.Write(nil, &in, []byte("abc")); st != fuse.OK {
				t.Fatal(st)
			}
			switch scenario {
			case "failed middle write":
				// A later successful offset must not hide a failed segment (#13737).

				in.Offset = 3
				if _, st := w.Write(nil, &in, []byte("def")); st != fuse.Status(syscall.ENOSPC) {
					t.Fatal(st)
				}
				w.option.Quota = 32
				in.Offset = 6
				if _, st := w.Write(nil, &in, []byte("ghi")); st == fuse.OK {
					t.Error("write extended past missing bytes")
				}
				fsyncStatus := sync()
				flushStatus := w.Flush(nil, &fuse.FlushIn{InHeader: in.InHeader, Fh: in.Fh})
				if fsyncStatus != fuse.Status(syscall.ENOSPC) || flushStatus != fsyncStatus {
					t.Error("failed sequence acknowledged")
				}
				// Linux can open the inode again before the old Release arrives.
				if fh.hasDirtySSEStage() || fh.entry.Entry.Attributes.FileSize != before.Attributes.FileSize {
					t.Fatal("a concurrent reopen would see abandoned staged data")
				}
				if got := f.stored(path); got == nil || got.Attributes.FileSize != before.Attributes.FileSize || got.CommitTsNs != before.CommitTsNs {
					t.Fatal("empty create changed before the last close")
				}
				w.Release(nil, &fuse.ReleaseIn{InHeader: in.InHeader, Fh: in.Fh})
				if f.stored(path) != nil || f.deletes != 1 || g.postCalls.Load() != 0 {
					t.Fatal("partial file was published")
				}
				return
			case "shutdown":
				if !w.hasUnflushedState(fh) || !w.flushOpenFiles() {
					t.Fatal("shutdown missed staged writes")
				}
			case "denied":
				fail(403)
				if sync() != fuse.EACCES || sync() != fuse.EACCES || fh.entry.Entry.Attributes.FileSize != 0 {
					t.Error("rejection lost or stale size exposed")
				}
				return
			case "throttle":
				fail(429)
				if sync() == fuse.OK || !fh.hasDirtySSEStage() {
					t.Fatal("throttle discarded stage")
				}
				fail(0)
				if sync() != fuse.OK {
					t.Fatal("retry failed")
				}
			case "refresh":
				f.failLookup.Store(true)
				st := sync()
				f.failLookup.Store(false)
				if st == fuse.OK || sync() != fuse.OK || fh.hasDirtySSEStage() || g.postCalls.Load() != 1 || fh.entry.Entry.CommitTsNs == before.CommitTsNs {
					t.Fatal("committed upload was replayed or not refreshed")
				}
			case "lost reply", "dropped reply":
				if scenario == "lost reply" {
					g.loseReply.Store(true)
				} else {
					g.dropReply.Store(true)
				}
				if sync() != fuse.OK && sync() != fuse.OK {
					t.Fatal("could not confirm committed upload")
				}
				if g.postCalls.Load() != 1 {
					t.Fatal("replayed an accepted upload")
				}
			case "stale":
				before.CommitTsNs++
				f.put(path, before)
				if sync() == fuse.OK || sync() == fuse.OK || f.stored(path).Attributes.FileSize != 0 {
					t.Fatal("peer revision lost or conflict forgotten")
				}
				return
			}
			if data, ok := g.decrypted("/b/pvc1/stage"); !ok || string(data) != "abc" {
				t.Fatal("published bytes differ")
			}
		})
	}
}

func TestCSISSEFailedStagingIOPreservesCommittedFile(t *testing.T) {
	w, f, g, fh, in := newSSEHandle(t)
	path := fh.FullPath()
	sync := func() fuse.Status { return w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}) }
	if _, st := w.Write(nil, &in, []byte("original")); st != fuse.OK || sync() != fuse.OK {
		t.Fatal("seed failed")
	}
	before := f.stored(path)
	if _, st := w.Write(nil, &in, []byte("changed!")); st != fuse.OK {
		t.Fatal(st)
	}
	if err := fh.sseStage.data.file.Close(); err != nil {
		t.Fatal(err)
	}
	in.Offset = 8
	if _, st := w.Write(nil, &in, []byte("more")); st == fuse.OK {
		t.Fatal("write on closed staging file succeeded")
	}
	if sync() == fuse.OK || sync() == fuse.OK {
		t.Fatal("sync forgot the failed write")
	}
	w.Release(nil, &fuse.ReleaseIn{InHeader: in.InHeader, Fh: in.Fh})
	if f.stored(path).CommitTsNs != before.CommitTsNs {
		t.Fatal("failed sequence replaced the live file")
	}
	if got, ok := g.decrypted("/b/pvc1/stage"); !ok || string(got) != "original" {
		t.Fatal("committed content changed")
	}
}

func TestCSISSEMetadataOnlyFlush(t *testing.T) {
	w, f, _, fh, in := newSSEHandle(t)
	fh.entry.Entry.Attributes.FileMode = 0600
	fh.dirtyMetadata.Store(true)
	if st := w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}); st != fuse.OK || fh.dirtyMetadata.Load() || f.stored(fh.FullPath()).Attributes.FileMode != 0600 {
		t.Fatalf("metadata not persisted: %v", st)
	}
}

func TestCSISSERejectedFlushShowsPeerFile(t *testing.T) {
	w, f, _, fh, in := newSSEHandle(t)
	path := fh.FullPath()
	if _, st := w.Write(nil, &in, []byte("abc")); st != fuse.OK {
		t.Fatal(st)
	}
	peer := f.stored(path)
	peer.CommitTsNs++
	peer.Content = []byte("peer bytes")
	peer.Attributes.FileSize = uint64(len(peer.Content))
	f.put(path, peer)
	if st := w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}); st == fuse.OK {
		t.Fatal("conflicting flush succeeded")
	}
	if fh.hasDirtySSEStage() || fh.entry.Entry.Attributes.FileSize != peer.Attributes.FileSize {
		t.Fatalf("handle size %d after the conflict, want the peer's %d", fh.entry.Entry.Attributes.FileSize, peer.Attributes.FileSize)
	}
	w.Release(nil, &fuse.ReleaseIn{InHeader: in.InHeader, Fh: in.Fh})
	got, _, st := w.lookupEntry(t.Context(), path)
	if st != fuse.OK || got == nil || got.FileSize != peer.Attributes.FileSize {
		t.Fatalf("lookup after conflict: %v, want peer size %d", st, peer.Attributes.FileSize)
	}
}

func TestCSISSEInterruptedWriteKeepsStage(t *testing.T) {
	w, _, g, fh, in := newSSEHandle(t)
	if _, st := w.Write(nil, &in, []byte("abc")); st != fuse.OK {
		t.Fatal(st)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if st := w.stageCSIEncryptedWrite(ctx, fh, 3, []byte("def"), false); st != fuse.EINTR {
		t.Fatal(st)
	}
	in.Offset = 3
	if _, st := w.Write(nil, &in, []byte("def")); st != fuse.OK {
		t.Fatalf("retry after an interrupt: %v", st)
	}
	if st := w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}); st != fuse.OK {
		t.Fatal(st)
	}
	if data, ok := g.decrypted("/b/pvc1/stage"); !ok || string(data) != "abcdef" {
		t.Fatalf("published %q", data)
	}
}

func TestCSISSERefusedFlushResendsAfterRecovery(t *testing.T) {
	w, f, g, _, in := newSSEHandle(t)
	sync := func() fuse.Status { return w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}) }
	if _, st := w.Write(nil, &in, []byte("abc")); st != fuse.OK {
		t.Fatal(st)
	}
	g.mu.Lock()
	g.failPUT, g.failCode = http.StatusBadRequest, "ExpiredToken"
	g.mu.Unlock()
	f.failLookup.Store(true)
	before := g.postCalls.Load()
	if st := sync(); st != fuse.EIO || g.postCalls.Load() != before+1 {
		t.Fatalf("expected one refused POST, status %v", st)
	}
	f.failLookup.Store(false)
	g.mu.Lock()
	g.failPUT, g.failCode = 0, ""
	g.mu.Unlock()
	if st := sync(); st != fuse.OK {
		t.Fatalf("first flush after the refusal cleared: %v", st)
	}
	if data, ok := g.decrypted("/b/pvc1/stage"); !ok || string(data) != "abc" {
		t.Fatalf("published %q", data)
	}
}

func TestCSISSEReconciledConflictRetiresStage(t *testing.T) {
	for _, confirmed := range []bool{false, true} {
		w, f, g, fh, in := newSSEHandle(t)
		path := fh.FullPath()
		sync := func() fuse.Status { return w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}) }
		if _, st := w.Write(nil, &in, []byte("abc")); st != fuse.OK {
			t.Fatal(st)
		}
		if confirmed {
			f.failLookup.Store(true)
		} else {
			g.mu.Lock()
			g.failPUT = http.StatusServiceUnavailable
			g.mu.Unlock()
		}
		if sync() == fuse.OK {
			t.Fatal("unconfirmed flush succeeded")
		}
		f.failLookup.Store(false)
		peer := f.stored(path)
		peer.CommitTsNs += 10
		peer.Content = []byte("peer bytes")
		peer.Chunks = nil
		peer.Attributes.FileSize = uint64(len(peer.Content))
		delete(peer.Extended, s3_constants.MountSSES3UploadKey)
		f.put(path, peer)
		want := fuse.Status(syscall.ESTALE)
		if confirmed {
			want = fuse.OK
		}
		if st := sync(); st != want {
			t.Fatalf("confirmed=%v: flush = %v, want %v", confirmed, st, want)
		}
		if st := sync(); st != want {
			t.Fatalf("confirmed=%v: second flush = %v, want %v", confirmed, st, want)
		}
		if fh.hasDirtySSEStage() || fh.entry.Entry.Attributes.FileSize != peer.Attributes.FileSize {
			t.Fatalf("confirmed=%v: stage kept or handle size %d, want the peer's %d", confirmed, fh.entry.Entry.Attributes.FileSize, peer.Attributes.FileSize)
		}
		w.Release(nil, &fuse.ReleaseIn{InHeader: in.InHeader, Fh: in.Fh})
	}
}

// StreamRenameEntry stamps the moved entry with a new revision, as the filer does.
func (f *csiSSETestFiler) StreamRenameEntry(r *filer_pb.StreamRenameEntryRequest, stream filer_pb.SeaweedFiler_StreamRenameEntryServer) error {
	f.mu.Lock()
	if hook := f.beforeRename; hook != nil {
		f.mu.Unlock()
		hook()
		f.mu.Lock()
	}
	oldPath, newPath := util.NewFullPath(r.OldDirectory, r.OldName), util.NewFullPath(r.NewDirectory, r.NewName)
	moved := f.entries[oldPath]
	if moved == nil {
		f.mu.Unlock()
		return fmt.Errorf("%s not found: %w", oldPath, filer_pb.ErrNotFound)
	}
	if target := f.entries[newPath]; moved.IsDirectory && target != nil && !target.IsDirectory {
		f.mu.Unlock()
		return fmt.Errorf("%s is not directory", newPath)
	}
	sourceRevision := moved.CommitTsNs
	if f.logTs < sourceRevision {
		f.logTs = sourceRevision
	}
	moved = proto.Clone(moved).(*filer_pb.Entry)
	moved.Name = r.NewName
	moved.CommitTsNs = f.nextTsLocked()
	f.entries[newPath] = moved
	delete(f.entries, oldPath)
	f.mu.Unlock()
	if err := stream.Send(&filer_pb.StreamRenameEntryResponse{
		Directory: r.OldDirectory,
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      &filer_pb.Entry{Name: r.OldName, CommitTsNs: sourceRevision},
			NewEntry:      proto.Clone(moved).(*filer_pb.Entry),
			NewParentPath: r.NewDirectory,
		},
		TsNs: moved.CommitTsNs,
	}); err != nil {
		return err
	}
	return stream.Send(&filer_pb.StreamRenameEntryResponse{
		Directory:         r.OldDirectory,
		EventNotification: &filer_pb.EventNotification{OldEntry: &filer_pb.Entry{Name: r.OldName}},
		TsNs:              moved.CommitTsNs,
	})
}

func TestCSISSERenameKeepsStagedWrites(t *testing.T) {
	w, f, g, fh, in := newSSEHandle(t)
	newPath := util.FullPath(w.option.FilerMountRootPath).Child("renamed")
	if _, st := w.Write(nil, &in, []byte("abc")); st != fuse.OK {
		t.Fatal(st)
	}
	if st := renameWithFlags(w, 1, "stage", "renamed", 0); st != fuse.OK {
		t.Fatalf("Rename = %v", st)
	}
	if st := w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}); st != fuse.OK {
		t.Fatalf("Fsync after rename = %v", st)
	}
	if fh.hasDirtySSEStage() || fh.FullPath() != newPath {
		t.Fatalf("handle at %s, stage kept: %v", fh.FullPath(), fh.hasDirtySSEStage())
	}
	if got := f.stored(newPath); got == nil || got.Attributes.FileSize != 3 {
		t.Fatalf("renamed entry %v, want the 3 staged bytes", got)
	}
	if data, ok := g.decrypted("/b/pvc1/stage"); !ok || string(data) != "abc" {
		t.Fatalf("published %q", data)
	}
}

func TestCSISSELateCommitOfLostPublication(t *testing.T) {
	for _, next := range []int{0, http.StatusServiceUnavailable, http.StatusPreconditionFailed} {
		w, f, g, fh, in := newSSEHandle(t)
		path := fh.FullPath()
		sync := func() fuse.Status { return w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}) }
		fail := func(status int) { g.mu.Lock(); g.failPUT = status; g.mu.Unlock() }
		if _, st := w.Write(nil, &in, []byte("abc")); st != fuse.OK {
			t.Fatal(st)
		}
		fail(http.StatusServiceUnavailable)
		if sync() == fuse.OK || len(fh.sseStage.priorIDs) != 1 {
			t.Fatal("unconfirmed publication not remembered")
		}
		// It commits after the lookup that found none.
		sum := md5.Sum([]byte("abc"))
		late := f.stored(path)
		late.CommitTsNs += 10
		late.Chunks = []*filer_pb.FileChunk{{FileId: "1,01", Size: 3, SseType: filer_pb.SSEType_SSE_S3}}
		late.Attributes.FileSize = 3
		late.Attributes.Md5 = sum[:]
		if late.Extended == nil {
			late.Extended = map[string][]byte{}
		}
		late.Extended[s3_constants.ExtETagKey] = []byte(hex.EncodeToString(sum[:]))
		late.Extended[s3_constants.MountSSES3UploadKey] = []byte(fh.sseStage.priorIDs[0])
		f.put(path, late)
		in.Offset = 3
		if _, st := w.Write(nil, &in, []byte("def")); st != fuse.OK {
			t.Fatal(st)
		}
		if next == http.StatusPreconditionFailed {
			// The gateway sees the late commit but the mount cannot read it yet.
			fail(0)
			f.failLookup.Store(true)
			if st := sync(); st != fuse.EIO || !fh.hasDirtySSEStage() {
				t.Fatalf("unconfirmed conflict: %v", st)
			}
			f.failLookup.Store(false)
		} else {
			fail(next)
		}
		if next == http.StatusServiceUnavailable {
			if st := sync(); st != fuse.EIO {
				t.Fatalf("%d: flush = %v, want EIO", next, st)
			}
			fail(0)
		}
		if st := sync(); st != fuse.OK {
			t.Fatalf("%d: flush after the late commit = %v", next, st)
		}
		if data, ok := g.decrypted("/b/pvc1/stage"); !ok || string(data) != "abcdef" {
			t.Fatalf("%d: published %q", next, data)
		}
		w.Release(nil, &fuse.ReleaseIn{InHeader: in.InHeader, Fh: in.Fh})
	}
}

func TestCSISSELostPublicationChangedByPeer(t *testing.T) {
	w, f, g, fh, in := newSSEHandle(t)
	path := fh.FullPath()
	sync := func() fuse.Status { return w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}) }
	if _, st := w.Write(nil, &in, []byte("abc")); st != fuse.OK {
		t.Fatal(st)
	}
	g.mu.Lock()
	g.failPUT = http.StatusServiceUnavailable
	g.mu.Unlock()
	if sync() == fuse.OK || len(fh.sseStage.priorIDs) != 1 {
		t.Fatal("unconfirmed publication not remembered")
	}
	// It commits late, then a native peer truncates it. The marker survives.
	late := f.stored(path)
	late.CommitTsNs += 10
	late.Attributes.FileSize = 0
	if late.Extended == nil {
		late.Extended = map[string][]byte{}
	}
	late.Extended[s3_constants.MountSSES3UploadKey] = []byte(fh.sseStage.priorIDs[0])
	// Create now publishes an empty object with a digest. Match the native
	// truncate path, which clears the digest and SSE metadata but keeps the ID.
	late.ClearContentDigest()
	late.ClearSSE()
	f.put(path, late)
	g.mu.Lock()
	g.failPUT = 0
	g.mu.Unlock()
	if st := sync(); st != fuse.Status(syscall.ESTALE) {
		t.Fatalf("flush over the peer's truncate = %v, want ESTALE", st)
	}
	if data, ok := g.decrypted("/b/pvc1/stage"); ok && len(data) != 0 {
		t.Fatalf("published %q over the peer's truncate", data)
	}
	w.Release(nil, &fuse.ReleaseIn{InHeader: in.InHeader, Fh: in.Fh})
}

func TestCSISSEUnsentRetryAfterRebase(t *testing.T) {
	w, f, g, fh, in := newSSEHandle(t)
	path := fh.FullPath()
	flush := func() fuse.Status { return w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}) }
	if _, st := w.Write(nil, &in, []byte("abc")); st != fuse.OK {
		t.Fatal(st)
	}
	g.mu.Lock()
	g.failPUT = http.StatusServiceUnavailable
	g.mu.Unlock()
	if flush() == fuse.OK || len(fh.sseStage.priorIDs) != 1 {
		t.Fatal("unconfirmed publication not remembered")
	}
	g.mu.Lock()
	g.failPUT = 0
	g.mu.Unlock()
	sum := md5.Sum([]byte("abc"))
	late := f.stored(path)
	late.CommitTsNs += 10
	late.Chunks = []*filer_pb.FileChunk{{FileId: "1,01", Size: 3, SseType: filer_pb.SSEType_SSE_S3}}
	late.Attributes.FileSize = 3
	late.Attributes.Md5 = sum[:]
	if late.Extended == nil {
		late.Extended = map[string][]byte{}
	}
	late.Extended[s3_constants.ExtETagKey] = []byte(hex.EncodeToString(sum[:]))
	late.Extended[s3_constants.MountSSES3UploadKey] = []byte(fh.sseStage.priorIDs[0])
	f.put(path, late)
	in.Offset = 3
	if _, st := w.Write(nil, &in, []byte("def")); st != fuse.OK {
		t.Fatal(st)
	}
	// The refusal leads to a rebase whose retry fails reading the staging file.
	staged := fh.sseStage.data.file
	saved := make(chan []byte, 1)
	var corrupt sync.Once
	g.onRefusal = func() {
		corrupt.Do(func() {
			info, err := staged.Stat()
			if err != nil {
				panic(err)
			}
			pages := make([]byte, info.Size())
			if _, err := staged.ReadAt(pages, 0); err != nil {
				panic(err)
			}
			if _, err := staged.WriteAt(make([]byte, len(pages)), 0); err != nil {
				panic(err)
			}
			saved <- pages
		})
	}
	if st := flush(); st != fuse.EIO || !fh.hasDirtySSEStage() {
		t.Fatalf("retry that sent nothing = %v", st)
	}
	var pages []byte
	select {
	case pages = <-saved:
	default:
		t.Fatal("flush failed before the gateway refused it")
	}
	if _, err := staged.WriteAt(pages, 0); err != nil {
		t.Fatal(err)
	}
	// A plain S3 overwrite carries a digest but no mount upload marker.
	peer := f.stored(path)
	peer.CommitTsNs += 10
	delete(peer.Extended, s3_constants.MountSSES3UploadKey)
	f.put(path, peer)
	if st := flush(); st != fuse.Status(syscall.ESTALE) {
		t.Fatalf("flush over the peer's overwrite = %v, want ESTALE", st)
	}
	if data, ok := g.decrypted("/b/pvc1/stage"); ok && len(data) != 0 {
		t.Fatalf("published %q over the peer's overwrite", data)
	}
	w.Release(nil, &fuse.ReleaseIn{InHeader: in.InHeader, Fh: in.Fh})
}

func TestCSISSELatePublicationKeepsQuotaCharge(t *testing.T) {
	t.Run("flush", func(t *testing.T) { checkCSILatePublicationQuota(t, false) })
	t.Run("resize", func(t *testing.T) { checkCSILatePublicationQuota(t, true) })
}

func checkCSILatePublicationQuota(t *testing.T, resize bool) {
	w, f, g, fh, in := newSSEHandle(t)
	w.option.Quota = 32
	path := fh.FullPath()
	sync := func() fuse.Status { return w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}) }
	fail := func(status int) { g.mu.Lock(); g.failPUT = status; g.mu.Unlock() }
	if _, st := w.Write(nil, &in, []byte("abc")); st != fuse.OK {
		t.Fatal(st)
	}
	fail(http.StatusServiceUnavailable)
	if sync() == fuse.OK || len(fh.sseStage.priorIDs) != 1 {
		t.Fatal("unconfirmed publication not remembered")
	}
	sum := md5.Sum([]byte("abc"))
	late := f.stored(path)
	late.CommitTsNs += 10
	late.Chunks = []*filer_pb.FileChunk{{FileId: "1,01", Size: 3, SseType: filer_pb.SSEType_SSE_S3}}
	late.Attributes.FileSize = 3
	late.Attributes.Md5 = sum[:]
	if late.Extended == nil {
		late.Extended = map[string][]byte{}
	}
	late.Extended[s3_constants.ExtETagKey] = []byte(hex.EncodeToString(sum[:]))
	late.Extended[s3_constants.MountSSES3UploadKey] = []byte(fh.sseStage.priorIDs[0])
	f.put(path, late)
	in.Offset = 3
	if _, st := w.Write(nil, &in, []byte("def")); st != fuse.OK {
		t.Fatal(st)
	}
	// The next uncertain publication finds the late one and rebases on it.
	retry := sync
	if resize {
		retry = func() fuse.Status { return w.resizeCSIEncryptedFile(t.Context(), fh, 15) }
	}
	if st := retry(); st != fuse.EIO || len(fh.sseStage.priorIDs) != 0 {
		t.Fatalf("flush = %v, want EIO after the rebase", st)
	}
	fail(http.StatusForbidden)
	if st := sync(); st != fuse.EACCES {
		t.Fatalf("flush = %v, want EACCES", st)
	}
	w.quotaMu.Lock()
	pending, published := w.ssePendingQuota, w.ssePublishedQuota
	w.quotaMu.Unlock()
	if pending != 0 || published != 3 {
		t.Fatalf("pending %d, published %d: want 0 and the late publication's 3 bytes", pending, published)
	}
	w.Release(nil, &fuse.ReleaseIn{InHeader: in.InHeader, Fh: in.Fh})
}

func TestCSISSELostShrinkKeepsEarlierUploadCharged(t *testing.T) {
	// Only a successful rollback rules out a late commit. Otherwise keep
	// the 3 bytes the unconfirmed upload sent charged, excluding the
	// 3 bytes appended after it that no request carried.
	for name, afterAppend := range map[string]func(*testing.T, *WFS, *csiSSETestFiler, *fakeSSES3Gateway, *FileHandle){
		"lost shrink": func(t *testing.T, w *WFS, f *csiSSETestFiler, g *fakeSSES3Gateway, fh *FileHandle) {
			// That upload can still commit; the owner cannot be asked until close.
			f.failLookup.Store(true)
			before := g.postCalls.Load()
			if st := w.resizeCSIEncryptedFile(t.Context(), fh, 0); st != fuse.EIO || g.postCalls.Load() != before+1 || fh.sseStage.resize == nil {
				t.Fatalf("shrink = %v after %d POSTs, pending resize %t: want EIO after one POST, pending", st, g.postCalls.Load()-before, fh.sseStage.resize != nil)
			}
		},
		"refused retry": func(_ *testing.T, _ *WFS, _ *csiSSETestFiler, g *fakeSSES3Gateway, _ *FileHandle) {
			g.mu.Lock()
			g.failPUT, g.failCode = http.StatusBadRequest, "ExpiredToken"
			g.mu.Unlock()
		},
	} {
		for _, refused := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/refuseRollback=%t", name, refused), func(t *testing.T) {
				w, f, g, fh, in := newSSEHandle(t)
				w.option.Quota = 32
				if _, st := w.Write(nil, &in, []byte("abc")); st != fuse.OK {
					t.Fatal(st)
				}
				g.mu.Lock()
				g.failPUT = http.StatusServiceUnavailable
				g.mu.Unlock()
				if st := w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}); st == fuse.OK || len(fh.sseStage.priorIDs) != 1 {
					t.Fatalf("flush = %v, unconfirmed publication not remembered", st)
				}
				in.Offset = 3
				if _, st := w.Write(nil, &in, []byte("def")); st != fuse.OK {
					t.Fatal(st)
				}
				afterAppend(t, w, f, g, fh)
				// Exercise both outcomes of the conditional delete with a
				// known owner. A mount without an owner is covered separately.
				w.lockClient = cluster.NewLockClient(w.option.GrpcDialOption, w.option.FilerAddresses[0])
				w.lockClient.SetRing(w.option.FilerAddresses, 1)
				path := fh.FullPath()
				before := f.stored(path)
				f.refuseRollback.Store(refused)
				w.Release(nil, &fuse.ReleaseIn{InHeader: in.InHeader, Fh: in.Fh})
				var want int64
				if refused {
					if !proto.Equal(before, f.stored(path)) || f.deletes != 0 {
						t.Fatal("fell back to an unconditional delete")
					}
					want = 3
				} else if f.stored(path) != nil || f.deletes != 1 {
					t.Fatal("abandoned create was not rolled back")
				}
				w.quotaMu.Lock()
				pending, published := w.ssePendingQuota, w.ssePublishedQuota
				w.quotaMu.Unlock()
				if pending != 0 || published != want {
					t.Fatalf("pending %d, published %d: want 0 and %d", pending, published, want)
				}
			})
		}
	}
}

func TestCSISSEPublishedFileRemovedByPeer(t *testing.T) {
	w, f, _, fh, in := newSSEHandle(t)
	path := fh.FullPath()
	sync := func() fuse.Status { return w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}) }
	if _, st := w.Write(nil, &in, []byte("abc")); st != fuse.OK {
		t.Fatal(st)
	}
	f.failLookup.Store(true)
	if sync() == fuse.OK {
		t.Fatal("unconfirmed flush succeeded")
	}
	f.failLookup.Store(false)
	f.mu.Lock()
	delete(f.entries, path)
	f.mu.Unlock()
	for i := 0; i < 2; i++ {
		f.failLookup.Store(i > 0)
		if st := sync(); st != fuse.OK {
			t.Fatalf("flush %d = %v, want OK for a published file", i, st)
		}
	}
	buf := make([]byte, 8)
	if n, _, err := fh.readFromChunks(buf, 0); err != nil || string(buf[:n]) != "abc" {
		t.Fatalf("descriptor reads %q, %v after the peer's unlink, want %q", buf[:n], err, "abc")
	}
	w.Release(nil, &fuse.ReleaseIn{InHeader: in.InHeader, Fh: in.Fh})
}

func TestCSISSERenameWhileWriting(t *testing.T) {
	w, f, _, fh, in := newSSEHandle(t)
	started, proceed := make(chan struct{}), make(chan struct{})
	resume := sync.OnceFunc(func() { close(proceed) })
	defer resume()
	f.mu.Lock()
	f.beforeRename = func() { close(started); <-proceed }
	f.mu.Unlock()
	renamed, written := make(chan fuse.Status, 1), make(chan fuse.Status, 1)
	go func() { renamed <- renameWithFlags(w, 1, "stage", "renamed", 0) }()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("rename did not start")
	}
	entered := make(chan struct{})
	go func() { close(entered); _, st := w.Write(nil, &in, []byte("abc")); written <- st }()
	<-entered
	select {
	case st := <-written:
		t.Fatalf("write crossed rename: %v", st)
	case <-time.After(50 * time.Millisecond):
	}
	resume()
	if st := <-renamed; st != fuse.OK {
		t.Fatal(st)
	}
	if st := <-written; st != fuse.OK {
		t.Fatal(st)
	}
	if st := w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}); st != fuse.OK {
		t.Fatal(st)
	}
	if e := f.stored(fh.FullPath()); e.Name != "renamed" || e.Attributes.FileSize != 3 {
		t.Fatal("write lost across rename")
	}
}

func TestCSISSERenameDrainsDescendants(t *testing.T) {
	w, f, _, fh, in := newSSEHandle(t)
	if _, st := w.Write(nil, &in, []byte("abc")); st != fuse.OK {
		t.Fatal(st)
	}
	if _, st := w.publishHandlesBelow(util.FullPath(w.option.FilerMountRootPath)); st != fuse.OK || fh.hasDirtySSEStage() || f.stored(fh.FullPath()).Attributes.FileSize != 3 {
		t.Fatalf("directory drain: %v", st)
	}
}

func TestCSISSEUnlinkedFailedWriteKeepsBytes(t *testing.T) {
	w, _, _, fh, in := newSSEHandle(t)
	if _, st := w.Write(nil, &in, []byte("abc")); st != fuse.OK {
		t.Fatal(st)
	}
	fh.isDeleted = true
	if _, st := w.Write(nil, &in, []byte("def")); st == fuse.OK {
		t.Fatal("write to detached handle")
	}
	buf := make([]byte, 3)
	if !fh.hasDirtySSEStage() {
		t.Fatal("discarded unlinked data")
	}
	if _, err := fh.sseStage.data.ReadAt(buf, 0); err != nil || string(buf) != "abc" {
		t.Fatalf("unlinked read: %v", err)
	}
}

func TestCSISSEUncertainReleaseReservesGrowth(t *testing.T) {
	w, f, _, _, in := newSSEHandle(t)
	w.option.Quota = 4
	if _, st := w.Write(nil, &in, []byte("abc")); st != fuse.OK {
		t.Fatal(st)
	}
	f.failLookup.Store(true)
	if st := w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}); st == fuse.OK {
		t.Fatal("readback succeeded")
	}
	w.Release(nil, &fuse.ReleaseIn{InHeader: in.InHeader, Fh: in.Fh})
	if !w.isOverQuotaAfter(2) || w.isOverQuotaAfter(1) {
		t.Fatal("uncertain release must keep 3 bytes charged")
	}
}

func TestCSISSEMetadataAfterStaging(t *testing.T) {
	w, f, _, fh, in := newSSEHandle(t)
	if _, st := w.Write(nil, &in, []byte("abc")); st != fuse.OK {
		t.Fatal(st)
	}
	var req fuse.SetAttrIn
	req.NodeId, req.Valid, req.Mtime = in.NodeId, fuse.FATTR_MTIME, 50
	if st := w.SetAttr(nil, &req, &fuse.AttrOut{}); st != fuse.OK {
		t.Fatal(st)
	}
	if st := w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}); st != fuse.OK {
		t.Fatal(st)
	}
	if a := f.stored(fh.FullPath()).Attributes; a.Mtime != 50 || a.FileSize != 3 {
		t.Fatalf("mtime=%d size=%d", a.Mtime, a.FileSize)
	}
}

func TestCSISSESameSizeMetadataAfterStaging(t *testing.T) {
	w, f, _, fh, in := newSSEHandle(t)
	if _, st := w.Write(nil, &in, []byte("abc")); st != fuse.OK {
		t.Fatal(st)
	}
	if st := w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}); st != fuse.OK {
		t.Fatal(st)
	}
	if _, st := w.Write(nil, &in, []byte("xyz")); st != fuse.OK {
		t.Fatal(st)
	}
	var req fuse.SetAttrIn
	req.NodeId, req.Valid, req.Size, req.Mtime = in.NodeId, fuse.FATTR_SIZE|fuse.FATTR_MTIME, 3, 50
	if st := w.SetAttr(nil, &req, &fuse.AttrOut{}); st != fuse.OK {
		t.Fatal(st)
	}
	if st := w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}); st != fuse.OK {
		t.Fatal(st)
	}
	if a := f.stored(fh.FullPath()).Attributes; a.Mtime != 50 || a.FileSize != 3 {
		t.Fatalf("mtime=%d size=%d", a.Mtime, a.FileSize)
	}
}

func TestCSISSEAcceptedStageAdoptsOwnerFromReadback(t *testing.T) {
	w, f, _, fh, in := newSSEHandle(t)
	path := fh.FullPath()
	sync := func() fuse.Status { return w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}) }
	if _, st := w.Write(nil, &in, []byte("abc")); st != fuse.OK {
		t.Fatal(st)
	}
	// A peer commits to the inode after the gateway accepted the upload, and
	// the lookup after the one that sees it fails.
	peerCommitted, failNext := false, false
	f.beforeLookup = func() {
		f.failLookup.Store(failNext)
		failNext = false
		if stored := f.stored(path); !peerCommitted && stored != nil && len(stored.Extended[s3_constants.MountSSES3UploadKey]) > 0 {
			peerCommitted, failNext = true, true
			stored.CommitTsNs += 10
			delete(stored.Extended, s3_constants.MountSSES3UploadKey)
			stored.Chunks, stored.Content = nil, []byte("0123456789")
			stored.Attributes.FileSize = 10
			f.put(path, stored)
		}
	}
	if st := sync(); st != fuse.OK {
		t.Fatal(st)
	}
	f.beforeLookup = nil
	f.failLookup.Store(false)
	if fh.sseStage != nil || filer.FileSize(fh.GetEntry().GetEntry()) != 10 {
		t.Fatalf("stage kept over the peer commit: size %d", filer.FileSize(fh.GetEntry().GetEntry()))
	}
	if st := sync(); st != fuse.OK {
		t.Fatal(st)
	}
}

func TestCSISSERenameFirstWriteRollback(t *testing.T) {
	for _, scenario := range []string{"denied", "quota", "intentional empty", "replaced before rename", "replaced at delete"} {
		t.Run(scenario, func(t *testing.T) {
			w, f, g, fh, in := newSSEHandle(t)
			old := fh.FullPath()
			original := f.stored(old)
			if scenario == "replaced before rename" {
				f.beforeRename = func() {
					peer := f.stored(old)
					peer.CommitTsNs++
					f.put(old, peer)
				}
			}
			if st := renameWithFlags(w, 1, "stage", "renamed", 0); st != fuse.OK {
				t.Fatal(st)
			}
			dst := fh.FullPath()
			moved := f.stored(dst)
			if dst == old || moved == nil || f.stored(old) != nil {
				t.Fatal("rename did not move the placeholder")
			}
			// Reuse the old name, including the original inode and metadata.
			original.CommitTsNs = moved.CommitTsNs + 1
			f.put(old, original)
			if scenario != "intentional empty" {
				if scenario == "denied" {
					g.mu.Lock()
					g.failPUT = http.StatusForbidden
					g.mu.Unlock()
					if _, st := w.Write(nil, &in, []byte("abc")); st != fuse.OK {
						t.Fatal(st)
					}
					if st := w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}); st != fuse.EACCES {
						t.Fatalf("publication: %v", st)
					}
				} else {
					w.option.Quota = 1
					if _, st := w.Write(nil, &in, []byte("abc")); st != fuse.Status(syscall.ENOSPC) {
						t.Fatalf("staging: %v", st)
					}
				}
			}
			if scenario == "replaced at delete" {
				f.beforeRollback = func(entry *filer_pb.Entry) { entry.CommitTsNs++ }
				moved.CommitTsNs++
			}
			w.Release(nil, &fuse.ReleaseIn{InHeader: in.InHeader, Fh: in.Fh})
			if !proto.Equal(f.stored(old), original) {
				t.Fatal("touched the reused old name")
			}
			if scenario == "denied" || scenario == "quota" {
				if f.stored(dst) != nil || f.deletes != 1 {
					t.Fatal("abandoned renamed placeholder")
				}
			} else if !proto.Equal(f.stored(dst), moved) || f.deletes != 0 {
				t.Fatal("changed an intentional empty file or a replacement")
			}
		})
	}
}

func TestCSISSEUnconfirmedFirstUploadKeepsQuotaWithoutOwner(t *testing.T) {
	w, f, g, fh, in := newSSEHandle(t)
	w.option.Quota = 4
	path := fh.FullPath()
	if _, st := w.Write(nil, &in, []byte("abc")); st != fuse.OK {
		t.Fatal(st)
	}
	g.delayCommit.Store(true)
	if st := w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}); st != fuse.EIO {
		t.Fatalf("unconfirmed upload: %v", st)
	}
	g.mu.Lock()
	commit := g.commitLater
	g.failPUT = http.StatusTooManyRequests
	g.mu.Unlock()
	if commit == nil {
		t.Fatal("missing deferred commit")
	}
	w.Release(nil, &fuse.ReleaseIn{InHeader: in.InHeader, Fh: in.Fh})
	if f.deletes != 0 || f.stored(path) == nil || !w.isOverQuotaAfter(2) {
		t.Fatal("rolled back or refunded an upload without a known owner")
	}
	// Model a previous owner finishing a checked transaction after the
	// reply from a different owner. A local delete cannot rule that out.
	commit()
	if f.stored(path).GetAttributes().GetFileSize() != 3 || !w.isOverQuotaAfter(2) || w.isOverQuotaAfter(1) {
		t.Fatalf("late upload lost its charge: pending %d, published %d", w.ssePendingQuota, w.ssePublishedQuota)
	}
}
