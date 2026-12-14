package mount

import (
	"bytes"
	"net/http"
	"syscall"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
)

func TestCSISSECreateUsesAcknowledgedRevision(t *testing.T) {
	w, f, g := newCSISSES3TestMount(t)
	f.replaceOnLookup.Store(true)
	var out fuse.CreateOut
	st := w.Create(nil, createIn(syscall.O_CREAT|syscall.O_EXCL|syscall.O_WRONLY), "peer", &out)
	if st != fuse.Status(syscall.ESTALE) || g.postCalls.Load() != 0 || string(f.stored("/buckets/b/pvc1/peer").GetContent()) != "peer" {
		t.Fatalf("adopted a replacement on create: %v", st)
	}
}

func TestCSISSEResizeRecovery(t *testing.T) {
	for _, scenario := range []string{"mixed quota", "lost reply", "committed refresh", "truncate regrow"} {
		t.Run(scenario, func(t *testing.T) {
			w, f, g, fh, in := newSSEHandle(t)
			if _, st := w.Write(nil, &in, []byte("abcdef")); st != fuse.OK {
				t.Fatal(st)
			}
			var req fuse.SetAttrIn
			req.NodeId, req.Fh, req.Valid, req.Size = in.NodeId, in.Fh, fuse.FATTR_SIZE|fuse.FATTR_FH, 3
			g.postCalls.Store(0)
			resize := func() fuse.Status { return w.SetAttr(nil, &req, &fuse.AttrOut{}) }
			switch scenario {
			case "mixed quota":
				w.option.Quota = 1
				w.IsOverQuota = true
				req.Valid |= fuse.FATTR_MTIME
				req.Mtime = 1300000111
				if st := resize(); st != fuse.Status(syscall.ENOSPC) || g.postCalls.Load() != 0 {
					t.Fatalf("mixed resize committed before rejection: %v", st)
				}
				return
			case "lost reply":
				g.loseReply.Store(true)
				if st := resize(); st != fuse.OK {
					t.Fatalf("could not reconcile resize: %v", st)
				}
			case "committed refresh":
				f.failLookup.Store(true)
				st := resize()
				f.failLookup.Store(false)
				if st != fuse.EIO {
					t.Fatalf("refresh should fail: %v", st)
				}
				if st := w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}); st != fuse.OK || g.postCalls.Load() != 1 {
					t.Fatalf("replayed resize: %v", st)
				}
			case "truncate regrow":
				if st := resize(); st != fuse.OK {
					t.Fatal(st)
				}
				req.Size = 6
				if st := resize(); st != fuse.OK {
					t.Fatal(st)
				}
				if got, _ := g.decrypted("/b/pvc1/stage"); !bytes.Equal(got, []byte{'a', 'b', 'c', 0, 0, 0}) {
					t.Error("truncated tail reappeared")
				}
				return
			}
			if fh.entry.Entry.Attributes.FileSize != 3 {
				t.Fatal("stale size")
			}
			in.Offset = 3
			if _, st := w.Write(nil, &in, []byte("XYZ")); st != fuse.OK {
				t.Fatal(st)
			}
			if st := w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}); st != fuse.OK {
				t.Fatal(st)
			}
			if got, _ := g.decrypted("/b/pvc1/stage"); string(got) != "abcXYZ" {
				t.Error("write following resize was lost")
			}
		})
	}
}

func TestCSISSERefusedResizeKeepsStagedWrites(t *testing.T) {
	w, f, g, _, in := newSSEHandle(t)
	if _, st := w.Write(nil, &in, []byte("abcdef")); st != fuse.OK {
		t.Fatal(st)
	}
	var req fuse.SetAttrIn
	req.NodeId, req.Fh, req.Valid, req.Size = in.NodeId, in.Fh, fuse.FATTR_SIZE|fuse.FATTR_FH, 3
	g.mu.Lock()
	g.failPUT, g.failCode = http.StatusBadRequest, "ExpiredToken"
	g.mu.Unlock()
	f.failLookup.Store(true)
	if st := w.SetAttr(nil, &req, &fuse.AttrOut{}); st == fuse.OK {
		t.Fatal("refused resize succeeded")
	}
	f.failLookup.Store(false)
	g.mu.Lock()
	g.failPUT, g.failCode = 0, ""
	g.mu.Unlock()
	if st := w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}); st != fuse.OK {
		t.Fatalf("flush after the refusal cleared: %v", st)
	}
	if data, ok := g.decrypted("/b/pvc1/stage"); !ok || string(data) != "abcdef" {
		t.Fatalf("published %q", data)
	}
}
