//go:build !freebsd

package mount

import (
	"context"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// staleEntryMount is a mount that remembers cached as /dir/file, inode 42,
// with no open handle, while the filer holds stored there.
func staleEntryMount(t *testing.T, cached, stored *filer_pb.Entry) (*WFS, *attributeCASFiler) {
	t.Helper()
	oldSleep := metadataFlushSleep
	metadataFlushSleep = func(context.Context, time.Duration) {}
	t.Cleanup(func() { metadataFlushSleep = oldSleep })
	wfs := newInvalidateTestWFS(t)
	wfs.atimeMap = make(map[uint64]time.Time)
	fake := &attributeCASFiler{entry: stored}
	startFakeFiler(t, wfs, fake)
	wfs.inodeToPath.Lookup(util.FullPath("/dir"), 1, true, false, 0, false)
	wfs.inodeToPath.Lookup(util.FullPath("/dir/file"), 1, false, false, 42, true)
	wfs.inodeToPath.MarkChildrenCached(util.FullPath("/dir"))
	if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/dir", cached), 1); err != nil {
		t.Fatal(err)
	}
	return wfs, fake
}

// otherFileEntry is attributeAppendEntry with chunks no remembered entry has.
func otherFileEntry(records int) *filer_pb.Entry {
	entry := attributeAppendEntry(records)
	for i, chunk := range entry.Chunks {
		chunk.Fid.FileKey = uint64(101 + i)
	}
	return entry
}

func staleSetXAttr(wfs *WFS) fuse.Status {
	return wfs.SetXAttr(nil, &fuse.SetXAttrIn{InHeader: fuse.InHeader{NodeId: 42}}, "user.test", []byte("new"))
}

func staleRemoveXAttr(wfs *WFS) fuse.Status {
	return wfs.RemoveXAttr(nil, &fuse.InHeader{NodeId: 42}, "user.remove")
}

func staleTruncate(wfs *WFS, size uint64) fuse.Status {
	in := &fuse.SetAttrIn{}
	in.NodeId, in.Valid, in.Size = 42, fuse.FATTR_SIZE, size
	return wfs.SetAttr(nil, in, &fuse.AttrOut{})
}

// wantStoredContent fails unless the filer still holds the chunks, content and
// size of want, and every update that reached it carried a write condition.
func wantStoredContent(t *testing.T, fake *attributeCASFiler, want *filer_pb.Entry) {
	t.Helper()
	if fake.unconditional != 0 {
		t.Errorf("%d of %d updates carried no write condition", fake.unconditional, fake.updates)
	}
	got := fake.entry
	if len(got.Chunks) != len(want.Chunks) || got.Attributes.FileSize != want.Attributes.FileSize || string(got.Content) != string(want.Content) {
		t.Fatalf("stored %d chunks, size %d; want %d chunks, size %d", len(got.Chunks), got.Attributes.FileSize, len(want.Chunks), want.Attributes.FileSize)
	}
	for i, chunk := range got.Chunks {
		if !proto.Equal(chunk, want.Chunks[i]) {
			t.Fatalf("stored chunk %d is %v, want %v", i, chunk, want.Chunks[i])
		}
	}
}

// The filer's entry has other chunks and another size than the remembered
// one: setxattr sets its key there and leaves the rest as stored.
func TestSetXAttrOnStaleEntryKeepsStoredContent(t *testing.T) {
	stored := otherFileEntry(300)
	wfs, fake := staleEntryMount(t, attributeAppendEntry(1), proto.Clone(stored).(*filer_pb.Entry))
	if code := staleSetXAttr(wfs); code != fuse.OK {
		t.Fatalf("setxattr: %v", code)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	wantStoredContent(t, fake, stored)
	if string(fake.entry.Extended["xattr-user.test"]) != "new" || string(fake.entry.Extended["xattr-user.other"]) != "keep" {
		t.Fatalf("stored attributes %v, want user.test set and user.other kept", fake.entry.Extended)
	}
}

// The same for removexattr. A key the filer's entry no longer has is answered
// as on a first attempt, and nothing is written.
func TestRemoveXAttrOnStaleEntryKeepsStoredContent(t *testing.T) {
	for _, tc := range []struct {
		name    string
		prepare func(stored *filer_pb.Entry)
		want    fuse.Status
	}{
		{"key stored", func(*filer_pb.Entry) {}, fuse.OK},
		{"key gone", func(stored *filer_pb.Entry) { delete(stored.Extended, "xattr-user.remove") }, fuse.ENOATTR},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stored := otherFileEntry(300)
			tc.prepare(stored)
			wfs, fake := staleEntryMount(t, attributeAppendEntry(1), proto.Clone(stored).(*filer_pb.Entry))
			if code := staleRemoveXAttr(wfs); code != tc.want {
				t.Fatalf("removexattr: %v, want %v", code, tc.want)
			}
			fake.mu.Lock()
			defer fake.mu.Unlock()
			wantStoredContent(t, fake, stored)
			if _, found := fake.entry.Extended["xattr-user.remove"]; found || string(fake.entry.Extended["xattr-user.other"]) != "keep" {
				t.Fatalf("stored attributes %v, want user.remove gone and user.other kept", fake.entry.Extended)
			}
			if tc.want != fuse.OK && (fake.updates != 1 || fake.conflicts != 1) {
				t.Fatalf("updates=%d conflicts=%d, want only the refused one", fake.updates, fake.conflicts)
			}
		})
	}
}

// Another mount removed a name of a hard-linked file: the entry sent must
// carry the link count the filer holds, or the filer takes the remembered,
// higher one and the file's chunks outlive its last name.
func TestStaleEntryUpdateKeepsStoredLinkCount(t *testing.T) {
	for _, tc := range []struct {
		name string
		op   func(*WFS) fuse.Status
	}{
		{"setxattr", staleSetXAttr},
		{"removexattr", staleRemoveXAttr},
		{"truncate", func(wfs *WFS) fuse.Status { return staleTruncate(wfs, 100) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cached := attributeAppendEntry(1)
			cached.HardLinkId, cached.HardLinkCounter = []byte("0123456789abcdef\x01"), 2
			stored := proto.Clone(cached).(*filer_pb.Entry)
			stored.HardLinkCounter = 1
			wfs, fake := staleEntryMount(t, cached, stored)
			if code := tc.op(wfs); code != fuse.OK {
				t.Fatalf("%s: %v", tc.name, code)
			}
			fake.mu.Lock()
			defer fake.mu.Unlock()
			// the fake stores the entry it is sent, as the filer takes its count
			if got := fake.entry.HardLinkCounter; fake.unconditional != 0 || got != 1 {
				t.Fatalf("sent link count %d, %d updates unconditional; want the filer's 1", got, fake.unconditional)
			}
		})
	}
}

// truncate(2) by path while the filer holds other chunks than the remembered
// entry: the stored chunks are cut, the remembered ones are not written back.
func TestTruncateByPathOnStaleEntryCutsStoredChunks(t *testing.T) {
	for _, tc := range []struct {
		name   string
		size   uint64
		chunks int
		last   uint64 // size of the last chunk kept
	}{
		{"shrink", 600, 3, 88},
		{"shrink below the remembered size", 100, 1, 100},
		{"grow", 2000, 4, 256},
		{"empty", 0, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stored := otherFileEntry(4) // 1024 bytes; the mount remembers 256
			wfs, fake := staleEntryMount(t, attributeAppendEntry(1), proto.Clone(stored).(*filer_pb.Entry))
			if code := staleTruncate(wfs, tc.size); code != fuse.OK {
				t.Fatalf("truncate: %v", code)
			}
			fake.mu.Lock()
			defer fake.mu.Unlock()
			want := proto.Clone(stored).(*filer_pb.Entry)
			want.Attributes.FileSize = tc.size
			if want.Chunks = want.Chunks[:tc.chunks]; tc.chunks > 0 {
				want.Chunks[tc.chunks-1].Size = tc.last
			}
			wantStoredContent(t, fake, want)
			if fake.conflicts != 1 || fake.updates != 2 {
				t.Fatalf("updates=%d conflicts=%d, want the remembered entry refused once", fake.updates, fake.conflicts)
			}
			if string(fake.entry.Extended["xattr-user.other"]) != "keep" || fake.entry.Attributes.Uid != 2000 {
				t.Fatalf("stored entry lost attributes: %v", fake.entry)
			}
			cached, _, err := wfs.metaCache.FindEntry(context.Background(), util.FullPath("/dir/file"))
			if err != nil || cached.FileSize != tc.size || len(cached.GetChunks()) != tc.chunks {
				t.Fatalf("the mount remembers %v (%v), want the entry the filer accepted", cached, err)
			}
		})
	}
}

// The name holds another file than the one the kernel's inode stands for:
// ESTALE, and the filer's entry is left as it is.
func TestStaleEntryUpdateOfAReplacedNameIsRefused(t *testing.T) {
	for _, tc := range []struct {
		name string
		op   func(*WFS) fuse.Status
	}{
		{"setxattr", staleSetXAttr},
		{"removexattr", staleRemoveXAttr},
		{"truncate", func(wfs *WFS) fuse.Status { return staleTruncate(wfs, 100) }},
		{"truncate to empty", func(wfs *WFS) fuse.Status { return staleTruncate(wfs, 0) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stored := otherFileEntry(8)
			stored.Attributes.Inode = 99
			wfs, fake := staleEntryMount(t, attributeAppendEntry(1), proto.Clone(stored).(*filer_pb.Entry))
			if code := tc.op(wfs); code != fuse.Status(syscall.ESTALE) {
				t.Fatalf("%s: %v, want ESTALE", tc.name, code)
			}
			fake.mu.Lock()
			defer fake.mu.Unlock()
			if !proto.Equal(fake.entry, stored) {
				t.Fatalf("the other file was changed: %v", fake.entry)
			}
			if fake.unconditional != 0 || fake.updates != 1 || fake.conflicts != 1 {
				t.Fatalf("updates=%d conflicts=%d unconditional=%d, want only the refused one", fake.updates, fake.conflicts, fake.unconditional)
			}
		})
	}
}

// A truncate up whose stored update lost its answer, or met a peer's same
// growth, is refused and replays on the grown entry, which grows nothing. The
// growth is still charged.
func TestTruncateByPathChargesGrowthWhoseAnswerWasLost(t *testing.T) {
	for _, tc := range []struct {
		name          string
		prepare       func(*attributeCASFiler)
		wantUpdates   int
		wantConflicts int
	}{
		// The first update is refused for the cached entry, the second is
		// stored and its answer lost, and its resend is refused.
		{"answer lost", func(s *attributeCASFiler) { s.lostAnswers = 1 }, 4, 2},
		{"refused on the grown entry", func(s *attributeCASFiler) {
			s.beforeUpdate = func(n int, e *filer_pb.Entry) {
				if n == 1 {
					e.Attributes.FileSize = 1024
				}
			}
		}, 2, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			atomic.StoreInt64(&uncommittedBytes, 0)
			t.Cleanup(func() { atomic.StoreInt64(&uncommittedBytes, 0) })
			remembered := attributeAppendEntry(1) // 256 bytes
			wfs, fake := staleEntryMount(t, remembered, proto.Clone(remembered).(*filer_pb.Entry))
			wfs.option.Quota = 100 << 20
			fake.mu.Lock()
			tc.prepare(fake)
			fake.mu.Unlock()
			if code := staleTruncate(wfs, 1024); code != fuse.OK {
				t.Fatalf("truncate: %v", code)
			}
			fake.mu.Lock()
			defer fake.mu.Unlock()
			if fake.entry.Attributes.FileSize != 1024 || fake.conflicts != tc.wantConflicts || fake.updates != tc.wantUpdates {
				t.Fatalf("stored size %d, conflicts %d, updates %d; want 1024, %d, %d", fake.entry.Attributes.FileSize, fake.conflicts, fake.updates, tc.wantConflicts, tc.wantUpdates)
			}
			if got := wfs.GetUncommittedBytes(); got != 1024-256 {
				t.Fatalf("uncommitted bytes: got %d, want %d", got, 1024-256)
			}
		})
	}
}

// A truncate by path whose stored cut lost its answer, after which the file
// left the path, may have cut that file: the caller gets EIO, not a status
// that has the path looked up and the truncate sent again.
func TestTruncateByPathWhoseAnswerWasLostBeforeTheFileLeft(t *testing.T) {
	for _, tc := range []struct {
		name string
		left func(*attributeCASFiler)
	}{
		{"renamed away", func(s *attributeCASFiler) { s.missing = true }},
		{"resend finds no entry", func(s *attributeCASFiler) { s.updateErr = status.Error(codes.NotFound, "renamed away") }},
		{"replaced", func(s *attributeCASFiler) { s.entry.Attributes.Inode = 99 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			remembered := attributeAppendEntry(1)
			wfs, fake := staleEntryMount(t, remembered, proto.Clone(remembered).(*filer_pb.Entry))
			fake.mu.Lock()
			fake.lostAnswers = 1
			fake.afterCommit = func() {
				fake.mu.Lock()
				tc.left(fake)
				fake.mu.Unlock()
			}
			fake.mu.Unlock()
			if code := staleTruncate(wfs, 0); code != fuse.EIO {
				t.Fatalf("truncate: %v, want EIO", code)
			}
		})
	}
}

// With two filers, a refusal or a missing entry is the first one's answer. It
// stored nothing, so the file that left the path is reported as such.
func TestAttributeChangeRefusedWithTwoFilersKeepsTheMissingEntry(t *testing.T) {
	for _, tc := range []struct {
		name string
		left func(*attributeCASFiler)
		want fuse.Status
	}{
		{"renamed away", func(s *attributeCASFiler) { s.missing = true }, fuse.ENOENT},
		{"resend finds no entry", func(s *attributeCASFiler) { s.updateErr = status.Error(codes.NotFound, "renamed away") }, fuse.ENOENT},
		{"replaced", func(s *attributeCASFiler) { s.entry.Attributes.Inode = 99 }, fuse.Status(syscall.ESTALE)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs, fake := staleEntryMount(t, attributeAppendEntry(1), otherFileEntry(1))
			wfs.option.FilerAddresses = append(wfs.option.FilerAddresses, wfs.option.FilerAddresses[0])
			fake.mu.Lock()
			tc.left(fake)
			fake.mu.Unlock()
			in := &fuse.SetAttrIn{}
			in.NodeId, in.Valid, in.Mode = 42, fuse.FATTR_MODE, 0600
			if code := wfs.SetAttr(nil, in, &fuse.AttrOut{}); code != tc.want {
				t.Fatalf("chmod: %v, want %v", code, tc.want)
			}
			fake.mu.Lock()
			defer fake.mu.Unlock()
			if fake.updates != 1 {
				t.Fatalf("%d updates, want one: the other filer has the same answer", fake.updates)
			}
		})
	}
}

// A truncate up whose stored update lost its answer, and whose reread then
// failed, still charges the growth the filer may hold.
func TestTruncateByPathChargesGrowthWhenRecoveryFails(t *testing.T) {
	atomic.StoreInt64(&uncommittedBytes, 0)
	t.Cleanup(func() { atomic.StoreInt64(&uncommittedBytes, 0) })
	remembered := attributeAppendEntry(1) // 256 bytes
	wfs, fake := staleEntryMount(t, remembered, proto.Clone(remembered).(*filer_pb.Entry))
	wfs.option.Quota = 100 << 20
	fake.mu.Lock()
	fake.lostAnswers = 1
	fake.afterCommit = func() {
		fake.mu.Lock()
		fake.lookupErr = status.Error(codes.Internal, "lookup failed")
		fake.mu.Unlock()
	}
	fake.mu.Unlock()
	if code := staleTruncate(wfs, 1024); code == fuse.OK {
		t.Fatal("truncate succeeded without a reread")
	}
	fake.mu.Lock()
	stored := fake.entry.Attributes.FileSize
	fake.mu.Unlock()
	if stored != 1024 {
		t.Fatalf("stored size %d, want 1024", stored)
	}
	if got := wfs.GetUncommittedBytes(); got != 1024-256 {
		t.Fatalf("uncommitted bytes: got %d, want %d", got, 1024-256)
	}
}
