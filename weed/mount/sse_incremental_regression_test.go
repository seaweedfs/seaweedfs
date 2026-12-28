package mount

import (
	"bytes"
	"crypto/rand"
	"fmt"
	"net/http"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"google.golang.org/protobuf/proto"
)

// Count the bytes read from the signed HTTP requests after each sync.
// A full rewrite of the prefix would grow from 2 MiB to 33 MiB here.
func TestIncrementalSSES3AppendTransfer(t *testing.T) {
	w, _, g, fh, in := newSSEHandle(t)
	w.option.SSES3Incremental = true
	defer w.Release(nil, &fuse.ReleaseIn{InHeader: in.InHeader, Fh: in.Fh})
	const step = 64 << 10
	data := make([]byte, 32*step)
	rand.Read(data)
	in.Flags, in.Size = syscall.O_APPEND, step
	posts := g.postCalls.Load()
	for i := 1; i <= 32; i++ {
		if n, st := w.Write(nil, &in, data[(i-1)*step:i*step]); st != fuse.OK || n != step {
			t.Fatalf("append %d: %d bytes, %v", i, n, st)
		}
		if g.postCalls.Load()-posts != int32(i-1) {
			t.Fatalf("append %d published before fsync", i)
		}
		fh.entryLock.Lock()
		if fh.sseStage == nil || fh.sseStage.data.aead == nil {
			fh.entryLock.Unlock()
			t.Fatal("missing encrypted stage")
		}
		stage := &fh.sseStage.data
		pages := len(stage.pages)
		work := &countingStageAEAD{AEAD: stage.aead}
		stage.aead = work
		fh.entryLock.Unlock()
		if pages != 1 {
			t.Fatalf("append %d staged %d pages, want one new page", i, pages)
		}
		var reads int64
		for pass := range 2 {
			if st := w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}); st != fuse.OK {
				t.Fatalf("fsync %d: %v", i, st)
			}
			// Use the same checksum and SDK buffering allowance as
			// TestCSISSES3SequentialWriteWork. A clean sync does no work.
			if pass == 0 {
				reads = work.opens.Load()
			}
			if reads == 0 || reads > 8 || work.opens.Load() != reads {
				t.Fatalf("append %d, sync %d: %d page decryptions", i, pass, work.opens.Load())
			}
			if got, count, gets := g.postBytes.Load(), g.postCalls.Load()-posts, g.getCalls.Load(); got != int64(i*step) || count != int32(i) || gets != 0 {
				t.Fatalf("append %d: sent %d bytes in %d POSTs, %d GETs", i, got, count, gets)
			}
		}
	}
	if got, ok := g.decrypted("/b/pvc1/stage"); !ok || !bytes.Equal(got, data) {
		t.Fatal("append sequence lost or duplicated bytes")
	}
}

// Model the gateway's split of the actual planned range, including a
// coalesced tail. A full rewrite every 256 appends breaks the byte budget.
func TestIncrementalSSES3SmallAppendBudget(t *testing.T) {
	for _, step := range []int64{1, 4096, 64 << 10} {
		for _, split := range []int64{1 << 20, 4 << 20} {
			t.Run(fmt.Sprintf("%d/%d", step, split), func(t *testing.T) {
				budget := int64(4)
				if step == 64<<10 {
					budget = 2
				}
				base := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{}}
				var sent int64
				for i := 1; i <= 16384; i++ {
					s := &sseCSIStage{base: base, baseSize: base.Attributes.FileSize}
					if i > 1 {
						s.startRanges(nil, "")
					}
					s.data.size += step
					rs, n := s.planRanges()
					sent += n
					start := s.data.size - n
					if n < step || n > 4<<20 || len(rs) > 1 || (len(rs) == 0 && start != 0) ||
						(len(rs) == 1 && (rs[0].Start != start || rs[0].End != s.data.size)) {
						t.Fatalf("append %d: %v, %d bytes", i, rs, n)
					}
					// All downloaded bytes also appear in a replacement POST.
					// Bound each prefix, including the first compaction.
					if sent > budget*s.data.size {
						t.Fatalf("append %d: sent %d bytes for %d", i, sent, s.data.size)
					}
					cs := base.Chunks
					for len(cs) > 0 && cs[len(cs)-1].Offset >= start {
						cs = cs[:len(cs)-1]
					}
					for off := start; off < s.data.size; off += split {
						cs = append(cs, &filer_pb.FileChunk{Offset: off, Size: uint64(min(split, s.data.size-off))})
					}
					base.Chunks, base.Attributes.FileSize = cs, uint64(s.data.size)
				}
			})
		}
	}
}

// Start just before a fold. Count actual gateway traffic and check that
// the signed POST preserves the old tail, not just its length.
func TestIncrementalSSES3FoldTransfer(t *testing.T) {
	w, f, g, fh, in := newSSEHandle(t)
	w.option.SSES3Incremental = true
	defer w.Release(nil, &fuse.ReleaseIn{InHeader: in.InHeader, Fh: in.Fh})
	const block = 64 << 10
	want := make([]byte, 128*block)
	rand.Read(want)
	write := func(b []byte) {
		t.Helper()
		in.Flags, in.Size = syscall.O_APPEND, uint32(len(b))
		if n, st := w.Write(nil, &in, b); st != fuse.OK || n != in.Size {
			t.Fatalf("append: %d bytes, %v", n, st)
		}
	}
	// The fixture splits the initial upload into 64 KiB chunks.
	write(want[:127*block])
	if st := w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}); st != fuse.OK {
		t.Fatal(st)
	}
	full := f.stored(fh.FullPath())
	if len(full.GetAttributes().GetMd5()) != 16 {
		t.Fatal("missing full-upload MD5")
	}
	original := full.Chunks
	if len(original) != 127 {
		t.Fatalf("initial layout: %d chunks", len(original))
	}
	before, posts := g.postBytes.Load(), g.postCalls.Load()
	// Count reads and writes through the encrypted backing file. A full
	// materialization would seal another 127 pages rather than 63.
	write(want[127*block:])
	fh.entryLock.Lock()
	if fh.sseStage == nil || fh.sseStage.partial == nil {
		fh.entryLock.Unlock()
		t.Fatal("expected an incremental tail")
	}
	stage := &fh.sseStage.data
	work := &countingStageAEAD{AEAD: stage.aead}
	stage.aead = work
	fh.entryLock.Unlock()
	if st := w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}); st != fuse.OK {
		t.Fatal(st)
	}
	if writes, reads := work.seals.Load(), work.opens.Load(); writes != 63 || reads < 64 || reads > 8*64 {
		t.Fatalf("encrypted staging page I/O: %d writes, %d reads", writes, reads)
	}
	if g.getCalls.Load() != 1 || g.getBytes.Load() != 63*block || g.postCalls.Load() != posts+1 || g.postBytes.Load()-before != 64*block {
		t.Fatalf("fold: %d GETs (%d bytes), %d POSTs (%d bytes)", g.getCalls.Load(), g.getBytes.Load(), g.postCalls.Load()-posts, g.postBytes.Load()-before)
	}
	published := f.stored(fh.FullPath())
	folded := published.Chunks
	layout := published.Extended[s3_constants.MountSSES3LayoutKey]
	wantETag := fmt.Sprintf("%s-%d", layout, len(folded))
	if len(layout) == 0 || len(published.Attributes.Md5) != 0 || string(published.Extended[s3_constants.ExtETagKey]) != wantETag {
		t.Fatal("the range upload must have a layout ETag and no full-object MD5")
	}
	if len(folded) != 65 || folded[64].Size != 64*block || folded[64].Offset != 64*block {
		t.Fatalf("expected a 4 MiB tail after 64 retained chunks, got %d chunks", len(folded))
	}
	for i, c := range original {
		if i < 64 && c.FileId != folded[i].FileId {
			t.Fatalf("prefix chunk %d replaced", i)
		}
		if c.FileId == folded[64].FileId {
			t.Fatalf("fold reused chunk %d", i)
		}
	}
	// The next append must use the new layout without folding it again.
	want = append(want, bytes.Repeat([]byte{7}, block)...)
	write(want[128*block:])
	if st := w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}); st != fuse.OK {
		t.Fatal(st)
	}
	after := f.stored(fh.FullPath()).Chunks
	if len(after) != 66 || after[64].FileId != folded[64].FileId || after[65].Size != block ||
		g.getCalls.Load() != 1 || g.postCalls.Load() != posts+2 || g.postBytes.Load()-before != 65*block {
		t.Fatalf("post-fold append: %d chunks, %d GETs, %d POSTs (%d bytes)", len(after), g.getCalls.Load(), g.postCalls.Load()-posts, g.postBytes.Load()-before)
	}
	if actual, ok := g.decrypted("/b/pvc1/stage"); !ok || !bytes.Equal(actual, want) {
		t.Fatal("fold lost or duplicated data")
	}
}

func checkSSERead(t *testing.T, w *WFS, in fuse.WriteIn, want []byte) {
	t.Helper()
	buf := make([]byte, len(want)+1) // Check EOF as well as content.
	res, st := w.Read(nil, &fuse.ReadIn{InHeader: in.InHeader, Fh: in.Fh, Size: uint32(len(buf))}, buf)
	if st != fuse.OK {
		t.Fatal(st)
	}
	defer res.Done()
	got, st := res.Bytes(buf)
	if st != fuse.OK || !bytes.Equal(got, want) {
		t.Fatalf("FUSE read: %v, got %d bytes, expected %d with identical content", st, len(got), len(want))
	}
}

func TestIncrementalSSES3MatchesFullWrite(t *testing.T) {
	const chunk = sseStagePageSize
	base := make([]byte, 6*chunk+17)
	rand.Read(base)
	// Cross a chunk boundary, overwrite part of the first edit, change a
	// disjoint chunk and extend past EOF with a zero-filled gap.
	edits := []struct{ off, size int }{{chunk - 9, 38}, {chunk + 3, 13}, {4*chunk + 7, 117}, {len(base) + 11, 19}}
	want := make([]byte, len(base)+30)
	copy(want, base)
	patches := make([][]byte, len(edits))
	for i, e := range edits {
		patches[i] = make([]byte, e.size)
		rand.Read(patches[i])
		copy(want[e.off:], patches[i])
	}
	for _, incremental := range []bool{false, true} {
		w, _, g, _, in := newSSEHandle(t)
		w.option.SSES3Incremental = incremental
		write := func(off int, data []byte) {
			t.Helper()
			in.Offset, in.Size = uint64(off), uint32(len(data))
			if n, st := w.Write(nil, &in, data); st != fuse.OK || n != in.Size {
				t.Fatalf("write at %d: %d bytes, %v", off, n, st)
			}
		}
		write(0, base)
		if st := w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}); st != fuse.OK {
			t.Fatal(st)
		}
		for i, e := range edits {
			write(e.off, patches[i])
		}
		checkSSERead(t, w, in, want)
		if st := w.Flush(nil, &fuse.FlushIn{InHeader: in.InHeader, Fh: in.Fh}); st != fuse.OK {
			t.Fatal(st)
		}
		w.Release(nil, &fuse.ReleaseIn{InHeader: in.InHeader, Fh: in.Fh})
		sent := len(want)
		if incremental {
			sent = 3*chunk + 30
		}
		if got := g.postBytes.Load() - int64(len(base)); got != int64(sent) {
			t.Fatalf("incremental=%v: sent %d bytes, want %d", incremental, got, sent)
		}
		if got, ok := g.decrypted("/b/pvc1/stage"); !ok || !bytes.Equal(got, want) {
			t.Fatalf("incremental=%v: committed content differs", incremental)
		}
		var out fuse.OpenOut
		if st := w.Open(nil, &fuse.OpenIn{InHeader: in.InHeader, Flags: syscall.O_RDONLY}, &out); st != fuse.OK {
			t.Fatal(st)
		}
		in.Fh = out.Fh
		checkSSERead(t, w, in, want)
		w.Release(nil, &fuse.ReleaseIn{InHeader: in.InHeader, Fh: in.Fh})
	}
}

// Start from a committed, eligible file so a successful first write really
// uses the incremental path. A later offset must never hide a failed segment.
func TestIncrementalSSES3FailedMiddleWrite(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status fuse.Status
	}{{"quota", fuse.Status(syscall.ENOSPC)}, {"staging", fuse.EIO}, {"range GET", fuse.EACCES}} {
		t.Run(tc.name, func(t *testing.T) {
			w, f, g, fh, in := newSSEHandle(t)
			w.option.SSES3Incremental = true
			base := make([]byte, 3*sseStagePageSize)
			rand.Read(base)
			w.option.Quota = int64(len(base) + 1)
			sync := func() fuse.Status { return w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}) }
			write := func(off int, data []byte) fuse.Status {
				in.Offset, in.Size = uint64(off), uint32(len(data))
				_, st := w.Write(nil, &in, data)
				return st
			}
			if write(0, base) != fuse.OK || sync() != fuse.OK {
				t.Fatal("seed failed")
			}
			path := fh.FullPath()
			before, posts := f.stored(path), g.postCalls.Load()
			if write(len(base), []byte{1}) != fuse.OK || fh.sseStage == nil || fh.sseStage.partial == nil {
				t.Fatal("missing incremental stage")
			}
			off := len(base) + 1
			switch tc.name {
			case "staging":
				off = len(base)
				if err := fh.sseStage.data.file.Close(); err != nil {
					t.Fatal(err)
				}
			case "range GET":
				off = sseStagePageSize + 7
				g.denyGET.Store(true)
			}
			if st := write(off, []byte{2}); st != tc.status {
				t.Fatalf("middle write: %v, want %v", st, tc.status)
			}
			w.option.Quota *= 2
			g.denyGET.Store(false)
			later := write(len(base)+2, []byte{3})
			synced := sync()
			flushed := w.Flush(nil, &fuse.FlushIn{InHeader: in.InHeader, Fh: in.Fh})
			if later != tc.status || synced != tc.status || flushed != tc.status {
				t.Fatalf("lost middle error: write=%v fsync=%v flush=%v", later, synced, flushed)
			}
			checkSSERead(t, w, in, base)
			w.Release(nil, &fuse.ReleaseIn{InHeader: in.InHeader, Fh: in.Fh})
			if g.postCalls.Load() != posts || !proto.Equal(f.stored(path), before) || w.ssePendingQuota != 0 {
				t.Fatal("aborted write published data, changed metadata or leaked quota")
			}
			if got, ok := g.decrypted("/b/pvc1/stage"); !ok || !bytes.Equal(got, base) {
				t.Fatal("failed sequence changed the original bytes")
			}
		})
	}
}

// A refused POST, a lost reply and a delayed commit need different retries.
// Start with clean remote chunks so replaying the tail as a full file fails.
func TestIncrementalSSES3FlushRecovery(t *testing.T) {
	for _, scenario := range []string{"throttle", "expired token", "denied", "lost reply", "dropped reply", "refresh", "late commit", "late with pending upload", "late sync", "late lookup", "late edit", "late failure", "other writer"} {
		t.Run(scenario, func(t *testing.T) {
			w, f, g, fh, in := newSSEHandle(t)
			w.option.SSES3Incremental = true
			w.option.Quota = 4 << 20
			defer w.Release(nil, &fuse.ReleaseIn{InHeader: in.InHeader, Fh: in.Fh})
			sync := func() fuse.Status { return w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}) }
			base := make([]byte, 2*sseStagePageSize)
			rand.Read(base)
			if _, st := w.Write(nil, &in, base); st != fuse.OK || sync() != fuse.OK {
				t.Fatal("seed failed")
			}
			before, posts := f.stored(fh.FullPath()), g.postCalls.Load()
			in.Flags = syscall.O_APPEND
			if _, st := w.Write(nil, &in, []byte("abc")); st != fuse.OK || fh.sseStage == nil || fh.sseStage.partial == nil {
				t.Fatal("missing incremental append")
			}
			want, attempts := append(bytes.Clone(base), "abc"...), int32(1)
			switch scenario {
			case "throttle", "expired token", "denied":
				g.mu.Lock()
				g.failPUT = http.StatusTooManyRequests
				if scenario == "expired token" {
					g.failPUT, g.failCode = http.StatusBadRequest, "ExpiredToken"
				} else if scenario == "denied" {
					g.failPUT = http.StatusForbidden
				}
				g.mu.Unlock()
				st := sync()
				g.mu.Lock()
				g.failPUT, g.failCode = 0, ""
				g.mu.Unlock()
				if st == fuse.OK || !proto.Equal(before, f.stored(fh.FullPath())) {
					t.Fatal("refused append was acknowledged")
				}
				if scenario == "denied" {
					if st != fuse.EACCES || sync() != fuse.EACCES || fh.hasDirtySSEStage() || g.postCalls.Load()-posts != 1 {
						t.Fatal("denied append was retried or kept")
					}
					checkSSERead(t, w, in, base)
					return
				}
				checkSSERead(t, w, in, want)
				attempts = 2
			case "lost reply":
				g.loseReply.Store(true)
			case "dropped reply":
				g.dropReply.Store(true)
			case "refresh":
				g.failRefresh.Store(true)
				if sync() != fuse.EIO {
					t.Fatal("missed refresh failure")
				}
				f.failLookup.Store(false)
			case "late commit", "late with pending upload", "late sync", "late lookup", "late edit", "late failure", "other writer":
				g.delayCommit.Store(true)
				if sync() != fuse.EIO {
					t.Fatal("missed uncertain upload")
				}
				if _, st := w.Write(nil, &in, []byte("def")); st != fuse.OK {
					t.Fatal(st)
				}
				g.mu.Lock()
				commit := g.commitLater
				g.mu.Unlock()
				if commit == nil {
					t.Fatal("gateway never received the delayed upload")
				}
				pending := scenario == "late with pending upload"
				if pending {
					g.delayCommit.Store(true)
					f.failLookup.Store(true)
					st := sync()
					f.failLookup.Store(false)
					if st != fuse.EIO || fh.sseStage == nil || fh.sseStage.uploadID == "" {
						t.Fatalf("second sync did not leave a pending upload: %v", st)
					}
				}
				commit()
				want = append(want, "def"...)
				attempts = 3 // Lost response, stale revision, rebased upload.
				if scenario == "late sync" {
					break
				}
				if scenario == "late commit" || pending {
					attempts = 2
					if pending {
						attempts++
					}
					// Read from offset zero before any further edit or sync.
					// The old ETag fails, but this is our own earlier upload.
					checkSSERead(t, w, in, want)
					if g.postCalls.Load() != posts+attempts-1 || !fh.hasDirtySSEStage() || w.ssePendingQuota != 3 || w.ssePublishedQuota != int64(len(base)+3) {
						t.Fatalf("read issued a POST or charged twice: pending %d, published %d", w.ssePendingQuota, w.ssePublishedQuota)
					}
					break
				}
				// Trigger a conditional GET before the next flush.
				in.Flags, in.Offset = 0, 9
				if scenario == "other writer" {
					peer := f.stored(fh.FullPath())
					peer.Extended[s3_constants.MountSSES3UploadKey] = []byte("peer")
					f.put(fh.FullPath(), peer)
					buf := make([]byte, 1)
					if _, st := w.Read(nil, &fuse.ReadIn{InHeader: in.InHeader, Fh: in.Fh, Size: 1}, buf); st != fuse.Status(syscall.ESTALE) {
						t.Fatalf("adopted a different upload: %v", st)
					}
				}
				if scenario == "late lookup" {
					f.failLookup.Store(true)
					_, st := w.Write(nil, &in, []byte{4})
					f.failLookup.Store(false)
					if st != fuse.EIO || !fh.hasDirtySSEStage() || w.ssePendingQuota != 6 || g.postCalls.Load() != posts+1 {
						t.Fatalf("lost a staged write on lookup failure: %v, pending %d", st, w.ssePendingQuota)
					}
				}
				g.denyGET.Store(scenario == "late failure")
				_, st := w.Write(nil, &in, []byte{3})
				g.denyGET.Store(false)
				if scenario != "late edit" && scenario != "late lookup" {
					expected := fuse.EACCES
					if scenario == "other writer" {
						expected = fuse.Status(syscall.ESTALE)
					}
					if st != expected || sync() != expected || g.postCalls.Load() != posts+1 || w.ssePendingQuota != 0 {
						t.Fatalf("rejected edit: %v, pending quota %d", st, w.ssePendingQuota)
					}
					if scenario == "late failure" && w.ssePublishedQuota != int64(len(base)+3) {
						t.Fatal("refunded committed growth")
					}
					checkSSERead(t, w, in, want[:len(base)+3])
					return
				}
				if st != fuse.OK || w.ssePendingQuota != 3 || w.ssePublishedQuota != int64(len(base)+3) {
					t.Fatalf("late edit: %v, pending %d, published %d", st, w.ssePendingQuota, w.ssePublishedQuota)
				}
				want[9] = 3
				attempts = 2
			}
			if st := sync(); st != fuse.OK || g.postCalls.Load()-posts != attempts || fh.hasDirtySSEStage() {
				t.Fatalf("recovery: %v, %d POSTs, want %d", st, g.postCalls.Load()-posts, attempts)
			}
			checkSSERead(t, w, in, want)
			if got, ok := g.decrypted("/b/pvc1/stage"); !ok || !bytes.Equal(got, want) {
				t.Fatal("the gateway did not store the recovered file")
			}
		})
	}
}

// Unlike a lost reply, a disconnect during the request body must leave
// the owner untouched and retain a complete stage for an explicit retry.
func TestIncrementalSSES3InterruptedUpload(t *testing.T) {
	w, f, g, fh, in := newSSEHandle(t)
	w.option.SSES3Incremental = true
	w.option.Quota = 4 << 20
	defer w.Release(nil, &fuse.ReleaseIn{InHeader: in.InHeader, Fh: in.Fh})
	sync := func() fuse.Status { return w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}) }
	in.Flags = syscall.O_APPEND
	data := make([]byte, 1<<20)
	rand.Read(data)
	const half = 1 << 19
	if _, st := w.Write(nil, &in, data[:half]); st != fuse.OK || sync() != fuse.OK {
		t.Fatal("seed failed")
	}
	before, posts, sent := f.stored(fh.FullPath()), g.postCalls.Load(), g.postBytes.Load()
	if _, st := w.Write(nil, &in, data[half:]); st != fuse.OK {
		t.Fatal(st)
	}
	g.cutBody.Store(true)
	if st := sync(); st != fuse.EIO || !fh.hasDirtySSEStage() || g.postCalls.Load() != posts+1 || g.postBytes.Load() != sent+half/2 {
		t.Fatalf("interrupted sync: %v, body bytes %d", st, g.postBytes.Load()-sent)
	}
	got, ok := g.decrypted("/b/pvc1/stage")
	if !ok || !bytes.Equal(got, data[:half]) || !proto.Equal(before, f.stored(fh.FullPath())) || w.ssePendingQuota != half {
		t.Fatal("partial publish or quota leak")
	}
	checkSSERead(t, w, in, data)
	if sync() != fuse.OK || sync() != fuse.OK || g.postCalls.Load() != posts+2 || w.ssePendingQuota != 0 || w.ssePublishedQuota != int64(len(data)) {
		t.Fatal("retry failed or charged twice")
	}
	if got, ok := g.decrypted("/b/pvc1/stage"); !ok || !bytes.Equal(got, data) {
		t.Fatal("retry lost or duplicated bytes")
	}
}

func TestIncrementalSSES3RenameOverOpenTarget(t *testing.T) {
	w, f, g, fh, in := newSSEHandle(t)
	w.option.SSES3Incremental = true
	defer w.Release(nil, &fuse.ReleaseIn{InHeader: in.InHeader, Fh: in.Fh})
	data := make([]byte, 2*sseStagePageSize)
	rand.Read(data)
	if _, st := w.Write(nil, &in, data); st != fuse.OK || w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}) != fuse.OK {
		t.Fatal("seed failed")
	}
	data[7] ^= 1
	in.Offset = 7
	if _, st := w.Write(nil, &in, data[7:8]); st != fuse.OK || fh.sseStage.partial == nil {
		t.Fatal("missing partial edit")
	}
	var out fuse.CreateOut
	if st := w.Create(nil, createIn(syscall.O_CREAT|syscall.O_RDWR), "replacement", &out); st != fuse.OK {
		t.Fatal(st)
	}
	w.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: out.NodeId}, Fh: out.Fh})
	path := fh.FullPath()
	before := f.stored(path)
	replace := func() fuse.Status { return renameWithFlags(w, 1, "replacement", "stage", 0) }
	g.denyGET.Store(true)
	if st := replace(); st != fuse.EACCES || !proto.Equal(f.stored(path), before) || fh.isDeleted {
		t.Fatalf("rename lost unreadable target: %v", st)
	}
	g.denyGET.Store(false)
	if st := replace(); st != fuse.OK || !fh.isDeleted || f.stored(path).Attributes.FileSize != 0 {
		t.Fatalf("rename: %v", st)
	}
	// The old name is no longer a source of bytes for this descriptor.
	g.denyGET.Store(true)
	checkSSERead(t, w, in, data)
}

func TestIncrementalSSES3ShrinkReadsOnlyRetainedBytes(t *testing.T) {
	w, f, g, fh, header, handle := openIncrementalSSES3(t)
	in := fuse.WriteIn{InHeader: header, Fh: handle, Offset: 128 << 10, Size: 3}
	if _, st := w.Write(nil, &in, []byte("abc")); st != fuse.OK || fh.sseStage.partial == nil {
		t.Fatalf("append: %v", st)
	}
	before := f.stored(fh.FullPath())
	shrink := func() fuse.Status {
		t.Helper()
		req := &fuse.SetAttrIn{}
		req.NodeId, req.Fh, req.Valid, req.Size = header.NodeId, handle, fuse.FATTR_SIZE|fuse.FATTR_FH, 17
		start := g.getBytes.Load()
		st := w.SetAttr(nil, req, &fuse.AttrOut{})
		if got := g.getBytes.Load() - start; got != 17 {
			t.Fatalf("shrink fetched %d bytes, want 17", got)
		}
		return st
	}
	g.mu.Lock()
	g.failPUT = http.StatusForbidden
	g.mu.Unlock()
	if st := shrink(); st != fuse.EACCES || !proto.Equal(before, f.stored(fh.FullPath())) {
		t.Fatalf("rejected shrink changed the published file: %v", st)
	}
	want := append(bytes.Repeat([]byte{5}, 128<<10), "abc"...)
	checkSSERead(t, w, in, want)
	g.mu.Lock()
	g.failPUT = 0
	g.mu.Unlock()
	if st := shrink(); st != fuse.OK {
		t.Fatal(st)
	}
	checkSSERead(t, w, in, want[:17])
}

// A missing response must not turn our own commit into a peer replacement.
func TestIncrementalSSES3DelayedPublication(t *testing.T) {
	for _, action := range []string{"unlink", "abort", "abort lookup unavailable", "cancel unlink", "denied unlink"} {
		t.Run(action, func(t *testing.T) {
			w, f, g, fh, header, handle := openIncrementalSSES3(t)
			w.option.Quota = 4 << 20
			path := fh.FullPath()
			in := fuse.WriteIn{InHeader: header, Fh: handle, Offset: 128 << 10, Size: 3}
			appendBytes := func(b string) {
				t.Helper()
				in.Flags = syscall.O_APPEND
				if _, st := w.Write(nil, &in, []byte(b)); st != fuse.OK {
					t.Fatal(st)
				}
			}
			appendBytes("abc")
			g.delayCommit.Store(true)
			if st := w.Fsync(nil, &fuse.FsyncIn{InHeader: header, Fh: handle}); st != fuse.EIO {
				t.Fatalf("lost reply: %v", st)
			}
			appendBytes("def")
			g.mu.Lock()
			commit := g.commitLater
			g.mu.Unlock()
			if commit == nil {
				t.Fatal("missing deferred commit")
			}
			if action == "abort" || action == "abort lookup unavailable" {
				g.denyGET.Store(true)
				f.failLookup.Store(action == "abort lookup unavailable")
				in.Flags, in.Offset, in.Size = 0, 9, 1
				_, st := w.Write(nil, &in, []byte{7})
				f.failLookup.Store(false)
				g.denyGET.Store(false)
				if st != fuse.EACCES || w.ssePendingQuota != 0 || w.ssePublishedQuota != 3 {
					t.Fatalf("abort: %v, pending %d, published %d", st, w.ssePendingQuota, w.ssePublishedQuota)
				}
				commit()
				if got := f.stored(path).Attributes.FileSize; got != 128<<10+3 {
					t.Fatalf("late size: %d", got)
				}
				return
			}
			dir, _ := w.inodeToPath.GetInode("/buckets/b/pvc1")
			unlink := func(cancel <-chan struct{}) fuse.Status {
				return w.Unlink(cancel, &fuse.InHeader{NodeId: dir}, "peer")
			}
			if action == "cancel unlink" {
				block, hit := make(chan struct{}), make(chan struct{}, 1)
				g.block, g.blockHit = block, hit
				endInterrupted(t, 0)
				cancel, done := make(chan struct{}), make(chan fuse.Status, 1)
				go func() { done <- unlink(cancel) }()
				select {
				case <-hit:
					close(cancel)
				case <-time.After(5 * time.Second):
					close(block)
					t.Fatal("missing range GET")
				}
				select {
				case st := <-done:
					close(block)
					if st != fuse.EINTR || fh.isDeleted || f.stored(path) == nil {
						t.Fatalf("cancelled unlink: %v", st)
					}
				case <-time.After(5 * time.Second):
					close(block)
					<-done
					t.Fatal("GET ignored FUSE cancellation")
				}
			}
			if action == "denied unlink" {
				g.denyGET.Store(true)
				st := unlink(nil)
				g.denyGET.Store(false)
				if st != fuse.EACCES || fh.isDeleted || f.stored(path) == nil {
					t.Fatalf("lost the only source for clean bytes: %v", st)
				}
			}
			commit()
			if st := unlink(nil); st != fuse.OK || !fh.isDeleted || f.stored(path) != nil {
				t.Fatalf("unlink: %v", st)
			}
			g.denyGET.Store(true)
			checkSSERead(t, w, in, append(bytes.Repeat([]byte{5}, 128<<10), "abcdef"...))
		})
	}
}

func TestIncrementalSSES3TTLRefusal(t *testing.T) {
	for _, scenario := range []string{"new TTL", "stale base", "ambiguous"} {
		t.Run(scenario, func(t *testing.T) {
			w, f, g, fh, header, handle := openIncrementalSSES3(t)
			w.option.Quota = 4 << 20
			base := f.stored(fh.FullPath())
			in := fuse.WriteIn{InHeader: header, Fh: handle, Offset: 128 << 10, Size: 3}
			if _, st := w.Write(nil, &in, []byte("abc")); st != fuse.OK {
				t.Fatal(st)
			}
			switch scenario {
			case "new TTL":
				g.requireFull.Store(true)
			case "stale base":
				g.mu.Lock()
				g.failPUT, g.failCode = http.StatusPreconditionFailed, "PreconditionFailed"
				g.mu.Unlock()
			case "ambiguous":
				g.mu.Lock()
				g.failPUT, g.failCode = http.StatusInternalServerError, "MountFullUploadRequired"
				g.mu.Unlock()
			}
			st := w.Fsync(nil, &fuse.FsyncIn{InHeader: header, Fh: handle})
			if scenario != "new TTL" {
				if st == fuse.OK || g.getCalls.Load() != 0 || g.postCalls.Load() != 1 || !proto.Equal(base, f.stored(fh.FullPath())) {
					t.Fatalf("unexpected retry on %s: %v, %d POSTs", scenario, st, g.postCalls.Load())
				}
				return
			}
			want := append(bytes.Repeat([]byte{5}, 128<<10), "abc"...)
			if st != fuse.OK || g.postCalls.Load() != 2 || g.postBytes.Load() != int64(3+len(want)) || g.getBytes.Load() != 128<<10 ||
				w.ssePublishedQuota != 3 || w.ssePendingQuota != 0 {
				t.Fatalf("TTL retry: %v, %d POSTs, %d GET bytes, %d published", st, g.postCalls.Load(), g.getBytes.Load(), w.ssePublishedQuota)
			}
			checkSSERead(t, w, in, want)
		})
	}
}

// Exercise the failed range through FUSE and the delayed gateway commit.
// Check actual published bytes, including the four bytes past the old EOF.
func TestIncrementalSSES3FailedExtensionRecovery(t *testing.T) {
	for _, scenario := range []string{"close", "exact retry", "covering retry", "truncate"} {
		t.Run(scenario, func(t *testing.T) {
			w, f, g, fh, header, handle := openIncrementalSSES3(t)
			w.option.Quota = 4 << 20
			const eof = 128 << 10
			const key = "/b/pvc1/peer"
			path := fh.FullPath()
			in := fuse.WriteIn{InHeader: header, Fh: handle}
			write := func(off uint64, data []byte, want fuse.Status) {
				t.Helper()
				in.Offset, in.Size = off, uint32(len(data))
				n, st := w.Write(nil, &in, data)
				if st != want || (want == fuse.OK && n != in.Size) || (want != fuse.OK && n != 0) {
					t.Fatalf("write at %d: %d, %v, want %v", off, n, st, want)
				}
			}
			syncFile := func() fuse.Status { return w.Fsync(nil, &fuse.FsyncIn{InHeader: header, Fh: handle}) }
			write(eof, []byte("abc"), fuse.OK)
			g.delayCommit.Store(true)
			if st := syncFile(); st != fuse.EIO {
				t.Fatalf("lost response: %v", st)
			}
			g.mu.Lock()
			commit := g.commitLater
			g.mu.Unlock()
			if commit == nil {
				t.Fatal("missing delayed publication")
			}
			commit()
			before, posts := f.stored(path), g.postCalls.Load()
			want := append(bytes.Repeat([]byte{5}, eof), "abc"...)
			edit := []byte("12345678")
			f.failLookup.Store(true)
			write(eof-1, edit, fuse.EIO)
			f.failLookup.Store(false)
			// Recovering the base on read must not clear the failed edit.
			checkSSERead(t, w, in, want)
			write(eof+7, []byte{9}, fuse.EIO)
			write(eof-1, edit[:7], fuse.EIO)
			write(eof, edit[1:], fuse.EIO)
			if syncFile() != fuse.EIO || w.Flush(nil, &fuse.FlushIn{InHeader: header, Fh: handle}) != fuse.EIO ||
				w.resizeCSIEncryptedFile(t.Context(), fh, eof) != fuse.EIO {
				t.Fatal("published or retained part of the failed range")
			}
			if g.postCalls.Load() != posts || !proto.Equal(before, f.stored(path)) || w.ssePendingQuota != 0 || w.ssePublishedQuota != 3 {
				t.Fatalf("unexpected publication or charge before retry: pending %d, published %d", w.ssePendingQuota, w.ssePublishedQuota)
			}
			switch scenario {
			case "close":
				w.Release(nil, &fuse.ReleaseIn{InHeader: header, Fh: handle})
				if !proto.Equal(before, f.stored(path)) || g.postCalls.Load() != posts {
					t.Fatal("final release published an incomplete edit")
				}
			case "truncate":
				if st := w.resizeCSIEncryptedFile(t.Context(), fh, eof-1); st != fuse.OK {
					t.Fatalf("discard failed range: %v", st)
				}
				want = want[:eof-1]
			default:
				start := eof - 1
				if scenario == "covering retry" {
					start--
					edit = append([]byte{4}, edit...)
				}
				write(uint64(start), edit, fuse.OK)
				write(eof+7, []byte{9}, fuse.OK)
				want = append(append(want[:start], edit...), 9)
				if st := syncFile(); st != fuse.OK || w.ssePendingQuota != 0 || w.ssePublishedQuota != 8 {
					t.Fatalf("retry: %v, pending %d, published %d", st, w.ssePendingQuota, w.ssePublishedQuota)
				}
				checkSSERead(t, w, in, want)
			}
			if got, ok := g.decrypted(key); !ok || !bytes.Equal(got, want) || f.stored(path).GetAttributes().GetFileSize() != uint64(len(want)) {
				t.Fatal("published content or length differs from the expected revision")
			}
		})
	}
}
func TestIncrementalSSES3ShortGetKeepsAppend(t *testing.T) {
	w, _, g, fh, header, handle := openIncrementalSSES3(t)
	const end = 128 << 10
	client := &deadlineSSEClient{t: t, client: g.server.Client(), keep: 1}
	w.option.SSES3Reader.cfg.HTTPClient = client
	write := func(off uint64, b byte) fuse.Status {
		_, st := w.Write(nil, &fuse.WriteIn{InHeader: header, Fh: handle, Offset: off, Size: 1}, []byte{b})
		return st
	}
	flush := func() fuse.Status { return w.Fsync(nil, &fuse.FsyncIn{InHeader: header, Fh: handle}) }
	if write(end, 7) != fuse.OK || write(9, 8) != fuse.EIO || client.cuts == 0 || fh.sseStage == nil || fh.sseWriteErr != fuse.OK {
		t.Fatal("short GET discarded the stage or latched an error")
	}
	if write(10, 9) != fuse.EIO || flush() != fuse.EIO || g.postCalls.Load() != 0 {
		t.Fatal("skipped the failed edit")
	}
	client.keep = 0
	if write(9, 8) != fuse.OK || flush() != fuse.OK {
		t.Fatal("retry failed")
	}
	want := append(bytes.Repeat([]byte{5}, end), 7)
	want[9] = 8
	if got, ok := g.decrypted("/b/pvc1/peer"); !ok || !bytes.Equal(got, want) {
		t.Fatal("retry lost the earlier append")
	}
}

func TestIncrementalSSES3TruncateAfterDelayedAppend(t *testing.T) {
	for _, size := range []uint64{0, 17} {
		w, f, g, fh, header, handle := openIncrementalSSES3(t)
		const end = 128 << 10
		in := &fuse.WriteIn{InHeader: header, Fh: handle, Offset: end, Size: 3}
		if _, st := w.Write(nil, in, []byte("abc")); st != fuse.OK {
			t.Fatal(st)
		}
		g.delayCommit.Store(true)
		if st := w.Fsync(nil, &fuse.FsyncIn{InHeader: header, Fh: handle}); st != fuse.EIO {
			t.Fatal(st)
		}
		g.mu.Lock()
		commit := g.commitLater
		g.mu.Unlock()
		if commit == nil {
			t.Fatal("missing delayed append")
		}
		commit()
		f.failLookup.Store(true)
		in.Offset = end - 1
		_, st := w.Write(nil, in, []byte("xyz"))
		f.failLookup.Store(false)
		if st != fuse.EIO {
			t.Fatal(st)
		}
		if st := w.resizeCSIEncryptedFile(t.Context(), fh, size); st != fuse.OK || f.stored(fh.FullPath()).GetAttributes().GetFileSize() != size {
			t.Fatalf("truncate to %d without intervening read: %v", size, st)
		}
	}
}
