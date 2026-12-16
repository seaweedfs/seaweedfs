package mount

import (
	"bytes"
	"context"
	"net"
	"net/http"
	"syscall"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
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
	for _, scenario := range []string{"mixed quota", "lost reply", "dropped reply", "committed refresh", "truncate regrow"} {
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
			case "lost reply", "dropped reply":
				if scenario == "lost reply" {
					g.loseReply.Store(true)
				} else {
					g.dropReply.Store(true)
				}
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
	before := g.postCalls.Load()
	if st := w.SetAttr(nil, &req, &fuse.AttrOut{}); st != fuse.EIO || g.postCalls.Load() != before+1 {
		t.Fatalf("expected one refused resize POST, status %v", st)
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

func TestCSISSEDelayedResize(t *testing.T) {
	for _, missingDigest := range []bool{false, true} {
		w, f, g, fh, in := newSSEHandle(t)
		w.option.Quota = 4096
		g.delayCommit.Store(true)
		var req fuse.SetAttrIn
		req.NodeId, req.Valid, req.Size = in.NodeId, fuse.FATTR_SIZE, 4096
		if missingDigest {
			req.Size = 0
		}
		if st := w.SetAttr(nil, &req, &fuse.AttrOut{}); st != fuse.EIO {
			t.Fatalf("resize: %v", st)
		}
		g.mu.Lock()
		commit := g.commitLater
		g.mu.Unlock()
		if commit == nil {
			t.Fatal("POST never reached the gateway")
		}
		calls := g.postCalls.Load()
		sync := func() fuse.Status { return w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}) }
		if !missingDigest && !w.isOverQuotaAfter(1) {
			t.Fatal("unconfirmed growth was refunded")
		}
		if st := sync(); st != fuse.EIO {
			t.Fatalf("owner unchanged: %v", st)
		}
		commit()
		if missingDigest {
			peer := f.stored(fh.FullPath())
			peer.CommitTsNs++
			peer.ClearContentDigest()
			peer.ClearSSE()
			f.put(fh.FullPath(), peer)
			if st := sync(); st != fuse.Status(syscall.ESTALE) {
				t.Fatalf("accepted a native truncate: %v", st)
			}
		} else if st := sync(); st != fuse.OK || fh.GetEntry().Attributes.FileSize != 4096 || g.postCalls.Load() != calls || fh.hasDirtySSEStage() {
			t.Fatalf("late resize readback: %v", st)
		} else {
			buf := make([]byte, 4096)
			res, st := w.Read(nil, &fuse.ReadIn{InHeader: in.InHeader, Fh: in.Fh, Size: uint32(len(buf))}, buf)
			if st != fuse.OK {
				t.Fatalf("read after the late resize: %v", st)
			}
			if got, _ := res.Bytes(buf); !bytes.Equal(got, make([]byte, 4096)) || g.postCalls.Load() != calls {
				t.Fatalf("read %d bytes after the late resize", len(got))
			}
		}
	}
}
func TestCSISSEAcceptedShrinkRefresh(t *testing.T) {
	w, f, g, fh, in := newSSEHandle(t)
	if _, st := w.Write(nil, &in, []byte("abcdef")); st != fuse.OK {
		t.Fatal(st)
	}
	if st := w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}); st != fuse.OK {
		t.Fatal(st)
	}
	g.failRefresh.Store(true)
	if st := w.resizeCSIEncryptedFile(t.Context(), fh, 0); st != fuse.EIO {
		t.Fatal(st)
	}
	f.failLookup.Store(false)
	var out fuse.AttrOut
	if st := w.GetAttr(nil, &fuse.GetAttrIn{InHeader: in.InHeader}, &out); st != fuse.OK || out.Size != 0 || out.Blocks != 0 {
		t.Fatalf("getattr: %v, size %d, blocks %d", st, out.Size, out.Blocks)
	}
	if st := w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}); st != fuse.OK {
		t.Fatal(st)
	}
}
func TestCSISSEExclusiveCreateRefresh(t *testing.T) {
	w, f, g := newCSISSES3TestMount(t)
	g.failRefresh.Store(true)
	var out fuse.CreateOut
	st := w.Create(nil, createIn(syscall.O_CREAT|syscall.O_EXCL|syscall.O_WRONLY), "empty", &out)
	if st != fuse.OK || out.Fh == 0 {
		t.Fatalf("lost exclusive create: %v", st)
	}
	f.failLookup.Store(false)
	if st := w.Fsync(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: out.NodeId}, Fh: out.Fh}); st != fuse.OK || g.postCalls.Load() != 1 {
		t.Fatalf("refresh: %v", st)
	}
}
func TestCSISSECancelledResizeKeepsWrites(t *testing.T) {
	w, _, g, fh, in := newSSEHandle(t)
	if _, st := w.Write(nil, &in, []byte("abcdef")); st != fuse.OK {
		t.Fatal(st)
	}
	before := g.postCalls.Load()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if st := w.resizeCSIEncryptedFile(ctx, fh, 3); st != fuse.EINTR || g.postCalls.Load() != before {
		t.Fatalf("cancelled resize %v", st)
	}
	if st := w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}); st != fuse.OK {
		t.Fatal(st)
	}
	if data, ok := g.decrypted("/b/pvc1/stage"); !ok || !bytes.Equal(data, []byte("abcdef")) {
		t.Fatal("lost original bytes")
	}
}

func TestCSISSEAtomicResizeMtime(t *testing.T) {
	w, f, g, fh, in := newSSEHandle(t)
	if _, st := w.Write(nil, &in, []byte("abcdef")); st != fuse.OK {
		t.Fatal(st)
	}
	if st := w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}); st != fuse.OK {
		t.Fatal(st)
	}
	var req fuse.SetAttrIn
	req.NodeId, req.Valid, req.Size, req.Mtime, req.Mtimensec = in.NodeId, fuse.FATTR_SIZE|fuse.FATTR_MTIME, 3, 946684800, 123
	f.afterUpdate = func() { t.Error("separate metadata RPC") }
	g.mu.Lock()
	g.failPUT = http.StatusForbidden
	g.mu.Unlock()
	if st := w.SetAttr(nil, &req, &fuse.AttrOut{}); st != fuse.EACCES || f.stored(fh.FullPath()).Attributes.FileSize != 6 {
		t.Fatalf("rejected change: %v", st)
	}
	g.mu.Lock()
	g.failPUT = 0
	g.mu.Unlock()
	if st := w.SetAttr(nil, &req, &fuse.AttrOut{}); st != fuse.OK {
		t.Fatal(st)
	}
	if a := f.stored(fh.FullPath()).Attributes; a.FileSize != 3 || a.Mtime != 946684800 || a.MtimeNs != 123 {
		t.Fatal("resize and timestamp did not commit together")
	}
}

// The kernel is told the staged size of an accepted shrink whose readback
// failed, so that is the size its reply record and Open compare.
func TestCSISSEUnconfirmedShrinkRecordsReplySize(t *testing.T) {
	w, f, _, fh, in := newSSEHandle(t)
	if _, st := w.Write(nil, &in, []byte("abcdefghij")); st != fuse.OK {
		t.Fatal(st)
	}
	if st := w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}); st != fuse.OK {
		t.Fatal(st)
	}
	if _, st := w.Write(nil, &in, []byte("A")); st != fuse.OK {
		t.Fatal(st)
	}
	var req fuse.SetAttrIn
	req.NodeId, req.Fh, req.Valid, req.Size = in.NodeId, in.Fh, fuse.FATTR_SIZE|fuse.FATTR_FH, 3
	f.failLookup.Store(true)
	st := w.SetAttr(nil, &req, &fuse.AttrOut{})
	f.failLookup.Store(false)
	if st != fuse.EIO {
		t.Fatalf("resize readback should fail: %v", st)
	}
	var out fuse.AttrOut
	if st := w.GetAttr(nil, &fuse.GetAttrIn{InHeader: in.InHeader}, &out); st != fuse.OK || out.Size != 3 {
		t.Fatalf("GetAttr = %v, size %d, want 3", st, out.Size)
	}
	if record := w.kernelAttrRecordOf(in.NodeId); record == nil || record.size != out.Size {
		t.Fatalf("recorded %+v for a reply of size %d", record, out.Size)
	}
	if got := w.handleKernelAttr(fh).size; got != 3 {
		t.Fatalf("Open compares size %d, want 3", got)
	}
}

func TestCSISSEUnreachableGatewayResize(t *testing.T) {
	w, _, g, fh, in := newSSEHandle(t)
	if _, st := w.Write(nil, &in, []byte("abcdef")); st != fuse.OK {
		t.Fatal(st)
	}
	closed, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	down := "https://" + closed.Addr().String()
	closed.Close()
	r := w.option.SSES3Reader
	setGateway := func(endpoints func(context.Context) ([]string, error)) {
		r.clientLock.Lock()
		r.endpoints, r.client = endpoints, nil
		r.clientLock.Unlock()
	}
	up := r.endpoints
	setGateway(func(context.Context) ([]string, error) { return []string{down}, nil })
	if st := w.resizeCSIEncryptedFile(t.Context(), fh, 3); st != fuse.EIO {
		t.Fatalf("resize with no gateway listening = %v", st)
	}
	setGateway(up)
	if st := w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}); st != fuse.OK {
		t.Fatalf("flush once the gateway is back = %v", st)
	}
	if data, ok := g.decrypted("/b/pvc1/stage"); !ok || string(data) != "abcdef" {
		t.Fatalf("published %q", data)
	}
}

func TestCSISSEResizeAdoptsNewerOwnerRevision(t *testing.T) {
	w, f, g, fh, in := newSSEHandle(t)
	path := fh.FullPath()
	if _, st := w.Write(nil, &in, []byte("abcdef")); st != fuse.OK {
		t.Fatal(st)
	}
	if st := w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}); st != fuse.OK {
		t.Fatal(st)
	}
	before := g.postCalls.Load()
	var peer *filer_pb.Entry
	f.beforeLookup = func() {
		if peer != nil || g.postCalls.Load() == before {
			return
		}
		// A peer's write lands between the shrink's commit and its readback.
		peer = f.stored(path)
		peer.CommitTsNs += 10
		delete(peer.Extended, s3_constants.MountSSES3UploadKey)
		f.put(path, peer)
	}
	if st := w.resizeCSIEncryptedFile(t.Context(), fh, 3); st != fuse.OK || peer == nil {
		t.Fatalf("resize = %v, peer write injected %t", st, peer != nil)
	}
	f.beforeLookup = nil
	if fh.sseStage != nil || fh.GetEntry().CommitTsNs != peer.CommitTsNs {
		t.Fatalf("stage %v, handle revision %d: want the owner's revision %d", fh.sseStage != nil, fh.GetEntry().CommitTsNs, peer.CommitTsNs)
	}
	w.Release(nil, &fuse.ReleaseIn{InHeader: in.InHeader, Fh: in.Fh})
}

func TestCSISSEConfirmTruncateAfterInterruptedWrite(t *testing.T) {
	w, _, g, fh, in := newSSEHandle(t)
	defer w.Release(nil, &fuse.ReleaseIn{InHeader: in.InHeader, Fh: in.Fh})
	w.option.Quota = 8
	if _, st := w.Write(nil, &in, []byte("abc")); st != fuse.OK {
		t.Fatal(st)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if st := w.stageCSIEncryptedWrite(ctx, fh, 3, []byte("def"), false); st != fuse.EINTR {
		t.Fatal(st)
	}
	g.delayCommit.Store(true)
	if st := w.resizeCSIEncryptedFile(t.Context(), fh, 3); st != fuse.EIO {
		t.Fatalf("lost truncate reply: %v", st)
	}
	g.mu.Lock()
	commit := g.commitLater
	g.mu.Unlock()
	if commit == nil {
		t.Fatal("missing delayed truncate")
	}
	calls := g.postCalls.Load()
	syncFile := func() fuse.Status { return w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}) }
	if st := syncFile(); st != fuse.EIO || fh.sseStage == nil || fh.sseStage.failedWrite != [2]uint64{3, 6} || g.postCalls.Load() != calls {
		t.Fatalf("an unconfirmed truncate must preserve the failed range without replay: %v", st)
	}
	commit()
	if st := syncFile(); st != fuse.OK || fh.hasDirtySSEStage() || g.postCalls.Load() != calls {
		t.Fatalf("late truncate must be confirmed without replay: %v", st)
	}
	if data, ok := g.decrypted("/b/pvc1/stage"); !ok || string(data) != "abc" || w.ssePendingQuota != 0 || w.ssePublishedQuota != 3 {
		t.Fatalf("unexpected contents or charge after truncate: %d/%d", w.ssePendingQuota, w.ssePublishedQuota)
	}
}
