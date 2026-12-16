package mount

import (
	"net/http"
	"syscall"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"google.golang.org/protobuf/proto"
)

func TestCSISSEFirstWriteRollback(t *testing.T) {
	for _, scenario := range []string{"denied", "unavailable", "retry", "replacement", "quota", "existing empty", "lost reply"} {
		t.Run(scenario, func(t *testing.T) {
			w, f, g, fh, in := newSSEHandle(t)
			path := fh.FullPath()
			release := func() { w.Release(nil, &fuse.ReleaseIn{InHeader: in.InHeader, Fh: in.Fh}) }
			sync := func() fuse.Status { return w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}) }
			empty := f.stored(path)
			if scenario == "existing empty" {
				release()
				if !proto.Equal(f.stored(path), empty) {
					t.Fatal("intentional empty create removed")
				}
				var out fuse.OpenOut
				if st := w.Open(nil, &fuse.OpenIn{InHeader: in.InHeader, Flags: syscall.O_RDWR}, &out); st != fuse.OK {
					t.Fatal(st)
				}
				in.Fh = out.Fh
			}
			w.option.Quota = 1024
			fail := func(status int) {
				g.mu.Lock()
				g.failPUT = status
				g.mu.Unlock()
			}
			want := fuse.EACCES
			switch scenario {
			case "retry", "unavailable":
				fail(http.StatusInternalServerError)
				want = fuse.EIO
			case "lost reply":
				g.dropReply.Store(true)
				want = fuse.OK
			case "quota":
				w.option.Quota = 1
				want = fuse.Status(syscall.ENOSPC)
			default:
				fail(http.StatusForbidden)
			}
			writeStatus := fuse.OK
			if scenario == "quota" {
				writeStatus = want
			}
			if _, st := w.Write(nil, &in, []byte("first")); st != writeStatus {
				t.Fatalf("write: %v", st)
			}
			if st := sync(); st != want {
				t.Fatalf("fsync: %v, want %v", st, want)
			}
			if scenario != "lost reply" && !proto.Equal(f.stored(path), empty) {
				t.Fatal("changed the empty file before final release")
			}
			if scenario == "retry" {
				fail(0)
			}
			// Race a byte-identical empty replacement with the guarded delete.
			// Only the revision changes, even the inode stays the same.
			if scenario == "replacement" {
				f.beforeRollback = func(current *filer_pb.Entry) { current.CommitTsNs++ }
				empty.CommitTsNs++
			}
			release()
			got := f.stored(path)
			switch scenario {
			case "unavailable":
				// A 5xx can arrive after commit. Without a known owner, a
				// conditional delete cannot rule out that late publication.
				if !proto.Equal(got, empty) || f.deletes != 0 || w.ssePendingQuota != 0 || w.ssePublishedQuota != 5 {
					t.Fatalf("uncertain create: deletes=%d quota=%d/%d", f.deletes, w.ssePendingQuota, w.ssePublishedQuota)
				}
			case "existing empty", "replacement":
				if !proto.Equal(got, empty) || f.deletes != 0 {
					t.Fatal("deleted or changed an unrelated empty file")
				}
			case "retry", "lost reply":
				body, ok := g.decrypted("/b/pvc1/stage")
				if !ok || string(body) != "first" || got.GetAttributes().GetFileSize() != 5 || f.deletes != 0 {
					t.Fatal("lost committed first upload")
				}
			default:
				if got != nil || f.deletes != 1 || w.ssePendingQuota != 0 || w.ssePublishedQuota != 0 {
					t.Fatalf("abandoned create: present=%t deletes=%d quota=%d/%d", got != nil, f.deletes, w.ssePendingQuota, w.ssePublishedQuota)
				}
			}
		})
	}
}

func TestCSISSEFirstWriteLastClose(t *testing.T) {
	w, f, g, fh, in := newSSEHandle(t)
	path := fh.FullPath()
	var other fuse.OpenOut
	if st := w.Open(nil, &fuse.OpenIn{InHeader: in.InHeader, Flags: syscall.O_RDWR}, &other); st != fuse.OK {
		t.Fatal(st)
	}
	if _, st := w.Write(nil, &in, []byte("first")); st != fuse.OK {
		t.Fatal(st)
	}
	g.mu.Lock()
	g.failPUT = http.StatusServiceUnavailable
	g.mu.Unlock()
	w.Release(nil, &fuse.ReleaseIn{InHeader: in.InHeader, Fh: in.Fh})
	if f.stored(path) == nil || f.deletes != 0 || !fh.hasDirtySSEStage() {
		t.Fatal("first close discarded the other descriptor's retry")
	}
	g.mu.Lock()
	g.failPUT = 0
	g.mu.Unlock()
	w.Release(nil, &fuse.ReleaseIn{InHeader: in.InHeader, Fh: other.Fh})
	if got := f.stored(path); got.GetAttributes().GetFileSize() != 5 || f.deletes != 0 {
		t.Fatal("last close lost the retried upload")
	}
}
