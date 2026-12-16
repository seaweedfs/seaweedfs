package mount

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/mount_write"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// Exercise FUSE Write and Fsync, the SDK signer, and the body actually sent
// over TLS. Only the one changed chunk of the 1 GiB base needs allocating.
func TestIncrementalSSES3Transfer(t *testing.T) {
	const chunk = 4 << 20
	const size = 256 * chunk
	const start = 128 * chunk
	const path = util.FullPath("/buckets/b/pvc1/large")
	for _, tc := range []struct {
		name   string
		offset int
		length int
		read   int
		sent   int
		deny   bool
	}{
		{"random", start + 17, 4096, chunk, chunk, false},
		{"whole chunk", start, chunk, 0, chunk, false},
		{"append", size, 1 << 20, 0, 1 << 20, false},
		{"read denied", start + 17, 4096, 0, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs, filer, _ := newCSISSES3TestMount(t)
			wfs.option.SSES3Incremental = true
			base := &filer_pb.Entry{Name: "large", CommitTsNs: 19,
				Attributes: &filer_pb.FuseAttributes{FileSize: size, FileMode: 0100644, Inode: 901, Crtime: 10},
				Extended:   map[string][]byte{s3_constants.ExtETagKey: []byte("original"), s3_constants.AmzServerSideEncryption: []byte("AES256"), s3_constants.SeaweedFSSSES3Key: []byte("test")}}
			for i := 0; i < 256; i++ {
				base.Chunks = append(base.Chunks, &filer_pb.FileChunk{Offset: int64(i * chunk), Size: chunk, FileId: fmt.Sprintf("1,%08x01", i+1), SseType: filer_pb.SSEType_SSE_S3, SseMetadata: []byte("wrapped")})
			}
			base.Extended[s3_constants.MountSSES3LayoutKey] = mount_write.Layout(wfs.option.Collection, base.Chunks)
			filer.put(path, base)
			patch := bytes.Repeat([]byte{42}, tc.length)
			original := bytes.Repeat([]byte{7}, chunk)
			want := bytes.Clone(patch)
			off := tc.offset
			if tc.read > 0 {
				off = start
				want = bytes.Clone(original)
				copy(want[tc.offset-start:], patch)
			}
			var gets, posts, received atomic.Int64
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("If-Match") != "\"original\"" || r.Header.Get("Authorization") == "" || r.URL.Path != "/b/pvc1/large" {
					t.Error("missing signed precondition or wrong key")
				}
				w.Header().Set(s3_constants.AmzServerSideEncryption, "AES256")
				switch r.Method {
				case http.MethodGet:
					gets.Add(1)
					if tc.deny {
						w.WriteHeader(http.StatusForbidden)
						return
					}
					if r.Header.Get("Range") != fmt.Sprintf("bytes=%d-%d", start, start+chunk-1) {
						t.Error("GET outside changed chunk")
					}
					w.Header().Set("ETag", "\"original\"")
					w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, start+chunk-1, size))
					w.Header().Set("Content-Length", fmt.Sprint(chunk))
					w.WriteHeader(206)
					n, _ := w.Write(original)
					received.Add(int64(n))
				case http.MethodPost:
					posts.Add(1)
					q := r.URL.Query()
					if q.Get(s3_constants.MountSSES3RangesQuery) != fmt.Sprintf("%d-%d", off, off+tc.sent) ||
						q.Get(s3_constants.MountSSES3RevisionQuery) != "19" || q.Get(s3_constants.MountSSES3CollectionQuery) != wfs.option.Collection ||
						r.ContentLength != int64(tc.sent) || r.Header.Get("Content-Encoding") == "aws-chunked" || len(r.TransferEncoding) != 0 {
						t.Error("wrong publication boundaries, size or CAS guard")
					}
					data, err := io.ReadAll(io.LimitReader(r.Body, chunk+1))
					sum := sha256.Sum256(data)
					if err != nil || !bytes.Equal(data, want) || r.Header.Get(s3_constants.AmzChecksumSHA256) != base64.StdEncoding.EncodeToString(sum[:]) {
						t.Error("POST bytes or checksum mismatch")
					}
					ack := filer.stored(path)
					ack.Attributes.FileSize = uint64(max(size, int64(tc.offset+tc.length)))
					ack.CommitTsNs++
					ack.Extended[s3_constants.MountSSES3UploadKey] = []byte(q.Get(s3_constants.MountSSES3UploadQuery))
					ack.Extended[s3_constants.ExtETagKey] = []byte("new")
					filer.put(path, ack)
					w.Header().Set("ETag", "\"new\"")
				default:
					t.Errorf("unexpected method %s", r.Method)
					w.WriteHeader(405)
				}
			}))
			defer srv.Close()
			reader, err := NewSSES3ReaderForMount(t.Context(), "/buckets", "/buckets/b/pvc1", srv.URL)
			if err != nil {
				t.Fatal(err)
			}
			reader.cfg.HTTPClient = srv.Client()
			wfs.option.SSES3Reader = reader
			header := fuse.InHeader{NodeId: wfs.inodeToPath.Lookup(path, 10, false, false, 901, true)}
			var out fuse.OpenOut
			if st := wfs.Open(nil, &fuse.OpenIn{InHeader: header, Flags: syscall.O_RDWR}, &out); st != fuse.OK {
				t.Fatal(st)
			}
			defer wfs.Release(nil, &fuse.ReleaseIn{InHeader: header, Fh: out.Fh})
			write := func(at int, b []byte) fuse.Status {
				_, st := wfs.Write(nil, &fuse.WriteIn{InHeader: header, Fh: out.Fh, Offset: uint64(at), Size: uint32(len(b))}, b)
				return st
			}
			sync := func() fuse.Status { return wfs.Fsync(nil, &fuse.FsyncIn{InHeader: header, Fh: out.Fh}) }
			st := write(tc.offset, patch)
			if tc.deny {
				if st != fuse.EACCES || sync() == fuse.OK || posts.Load() != 0 || gets.Load() != 1 {
					t.Fatalf("denied edit: %v, GET=%d POST=%d", st, gets.Load(), posts.Load())
				}
				return
			}
			if st != fuse.OK {
				t.Fatal(st)
			}
			if tc.read > 0 && write(tc.offset+1, patch[1:]) != fuse.OK {
				t.Fatal("second write")
			}
			if st := sync(); st != fuse.OK {
				t.Fatal(st)
			}
			if st := sync(); st != fuse.OK {
				t.Fatal(st)
			}
			if gets.Load() != int64(tc.read/chunk) || received.Load() != int64(tc.read) || posts.Load() != 1 {
				t.Fatalf("GET=%d bytes=%d POST=%d", gets.Load(), received.Load(), posts.Load())
			}
		})
	}
}

func TestIncrementalSSES3SharedPage(t *testing.T) {
	wfs, _, gw := newCSISSES3TestMount(t)
	const key = "/b/pvc1/edge"
	const etag = "\"base\""
	old := bytes.Repeat([]byte{9}, 111)
	iv := make([]byte, 16)
	gw.objects[key] = encryptedFakeObject{ciphertext: gw.cryptCTR(iv, old), iv: iv, etag: etag}
	base := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{FileSize: 111}, Chunks: []*filer_pb.FileChunk{
		{Offset: 0, Size: 17}, {Offset: 17, Size: 64}, {Offset: 81, Size: 30},
	}}
	s := &sseCSIStage{data: sseStageFile{dir: t.TempDir()}, base: base, baseSize: 111, baseETag: etag}
	defer s.data.close()
	ctx := context.Background()
	s.startRanges(wfs.option.SSES3Reader, "/buckets"+key)
	expected := append(bytes.Clone(old), 0, 0, 0, 7)
	for _, at := range []int64{114, 2, 88} {
		if err := s.writeAt(ctx, []byte{7}, at); err != nil {
			t.Fatal(err)
		}
		expected[at] = 7
	}
	b := make([]byte, len(expected))
	if _, err := s.readAt(ctx, b, 0); err != nil || !bytes.Equal(b, expected) {
		t.Fatalf("mixed staged read: %v", err)
	}
	// The first replacement ends mid-CTR-block. A full upload must fill
	// the cold gap, even though the same page already contains dirty bytes.
	if rs, n := s.planRanges(); rs != nil || n != int64(len(expected)) {
		t.Fatal("unsafe split")
	}
	if err := s.materialize(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.data.ReadAt(b, 0); err != nil || !bytes.Equal(b, expected) {
		t.Fatalf("bad materialization: %v", err)
	}
}

func TestIncrementalSSES3ReadCleanRun(t *testing.T) {
	wfs, _, gw := newCSISSES3TestMount(t)
	const key = "/b/pvc1/run"
	const etag = "\"run\""
	old := make([]byte, 64)
	for i := range old {
		old[i] = byte(i)
	}
	iv := make([]byte, 16)
	gw.objects[key] = encryptedFakeObject{ciphertext: gw.cryptCTR(iv, old), iv: iv, etag: etag}
	base := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{FileSize: 64}}
	for off := int64(0); off < 64; off += 8 {
		base.Chunks = append(base.Chunks, &filer_pb.FileChunk{Offset: off, Size: 8})
	}
	s := &sseCSIStage{data: sseStageFile{dir: t.TempDir()}, base: base, baseSize: 64, baseETag: etag}
	defer s.data.close()
	ctx := context.Background()
	s.startRanges(wfs.option.SSES3Reader, "/buckets"+key)
	if err := s.writeAt(ctx, bytes.Repeat([]byte{7}, 8), 24); err != nil {
		t.Fatal(err)
	}
	expected := bytes.Clone(old)
	copy(expected[24:32], bytes.Repeat([]byte{7}, 8))
	gw.getCalls.Store(0)
	b := make([]byte, 60)
	if _, err := s.readAt(ctx, b, 2); err != nil || !bytes.Equal(b, expected[2:62]) {
		t.Fatalf("staged read: %v", err)
	}
	if got := gw.getCalls.Load(); got != 2 {
		t.Fatalf("clean runs on both sides of one dirty chunk took %d GETs", got)
	}
}

// A MiB per fsync stays incremental until the configured manifest limit.
// The transfer test above exercises the same planner through the SDK.
func TestIncrementalSSES3AppendBudget(t *testing.T) {
	const mb = 1 << 20
	base := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{}}
	var total int64
	steps := min(1024, filer.ManifestBatch-1)
	for i := int64(0); i < steps; i++ {
		stage := &sseCSIStage{base: base, baseSize: base.Attributes.FileSize}
		if i != 0 {
			stage.startRanges(nil, "")
		}
		stage.data.size += mb
		ranges, sent := stage.planRanges()
		if sent != mb || i > 0 && (len(ranges) != 1 || ranges[0].Start != int64(i*mb)) {
			t.Fatalf("append %d planned %d bytes (%v)", i, sent, ranges)
		}
		total += sent
		base.Chunks = append(base.Chunks, &filer_pb.FileChunk{Offset: int64(i * mb), Size: mb})
		base.Attributes.FileSize += mb
	}
	if total != steps*mb {
		t.Fatalf("cumulative upload: %d", total)
	}
	if steps+1 == filer.ManifestBatch {
		stage := &sseCSIStage{base: base, baseSize: base.Attributes.FileSize}
		stage.startRanges(nil, "")
		stage.data.size += mb
		if rs, sent := stage.planRanges(); rs != nil || sent != stage.data.size {
			t.Fatalf("manifest threshold: planned %d bytes (%v)", sent, rs)
		}
	}
}

func TestIncrementalSSES3StreamLargeChunk(t *testing.T) {
	w, _, g := newCSISSES3TestMount(t)
	const key = "/b/pvc1/stream"
	const etag = "\"pinned\""
	const size = 9<<20 + 33
	src := bytes.Repeat([]byte{19}, size)
	iv := make([]byte, 16)
	g.objects[key] = encryptedFakeObject{ciphertext: g.cryptCTR(iv, src), iv: iv, etag: etag}
	base := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{FileSize: size}, Chunks: []*filer_pb.FileChunk{{Size: size}}}
	s := &sseCSIStage{data: sseStageFile{dir: t.TempDir()}, base: base, baseSize: size, baseETag: etag}
	defer s.data.close()
	s.startRanges(w.option.SSES3Reader, "/buckets"+key)
	if err := s.writeAt(t.Context(), []byte{7}, 8<<20); err != nil {
		t.Fatal(err)
	}
	src[8<<20] = 7
	b := make([]byte, len(src))
	if _, err := s.data.ReadAt(b, 0); err != nil || !bytes.Equal(b, src) || g.getCalls.Load() != 1 {
		t.Fatalf("streamed chunk: %v, GETs=%d", err, g.getCalls.Load())
	}
}

// openIncrementalSSES3 opens an eligible two-chunk file at /buckets/b/pvc1/peer.
func openIncrementalSSES3(t *testing.T) (*WFS, *csiSSETestFiler, *fakeSSES3Gateway, *FileHandle, fuse.InHeader, uint64) {
	const chunk = 64 << 10
	wfs, f, g := newCSISSES3TestMount(t)
	wfs.option.SSES3Incremental = true
	path := util.FullPath("/buckets/b/pvc1/peer")
	base := &filer_pb.Entry{Name: "peer", CommitTsNs: 19,
		Attributes: &filer_pb.FuseAttributes{FileSize: 2 * chunk, FileMode: 0100644, Inode: 902, Crtime: 10},
		Extended:   map[string][]byte{s3_constants.ExtETagKey: []byte("base"), s3_constants.AmzServerSideEncryption: []byte("AES256"), s3_constants.SeaweedFSSSES3Key: []byte("test")}}
	for i := 0; i < 2; i++ {
		base.Chunks = append(base.Chunks, &filer_pb.FileChunk{Offset: int64(i * chunk), Size: chunk, FileId: fmt.Sprintf("1,%08x01", i+1), SseType: filer_pb.SSEType_SSE_S3, SseMetadata: []byte("wrapped")})
	}
	base.Extended[s3_constants.MountSSES3LayoutKey] = mount_write.Layout(wfs.option.Collection, base.Chunks)
	f.put(path, base)
	iv := make([]byte, 16)
	g.objects["/b/pvc1/peer"] = encryptedFakeObject{ciphertext: g.cryptCTR(iv, bytes.Repeat([]byte{5}, 2*chunk)), iv: iv, etag: `"base"`}
	header := fuse.InHeader{NodeId: wfs.inodeToPath.Lookup(path, 10, false, false, 902, true)}
	var out fuse.OpenOut
	if st := wfs.Open(nil, &fuse.OpenIn{InHeader: header, Flags: syscall.O_RDWR}, &out); st != fuse.OK {
		t.Fatal(st)
	}
	t.Cleanup(func() {
		if wfs.GetHandle(FileHandleId(out.Fh)) != nil {
			wfs.Release(nil, &fuse.ReleaseIn{InHeader: header, Fh: out.Fh})
		}
	})
	return wfs, f, g, wfs.GetHandle(FileHandleId(out.Fh)), header, out.Fh
}

// Once a peer has replaced or removed the revision the stage reads clean
// bytes from, those bytes are gone and cannot hold the name.
func TestIncrementalSSES3UnlinkAfterPeerReplacement(t *testing.T) {
	const key = "/b/pvc1/peer"
	for name, peer := range map[string]func(*fakeSSES3Gateway){
		"replaced": func(g *fakeSSES3Gateway) {
			obj := g.objects[key]
			obj.etag = `"peer"`
			g.objects[key] = obj
		},
		"removed": func(g *fakeSSES3Gateway) { delete(g.objects, key) },
	} {
		t.Run(name, func(t *testing.T) {
			wfs, f, g, fh, header, handle := openIncrementalSSES3(t)
			if _, st := wfs.Write(nil, &fuse.WriteIn{InHeader: header, Fh: handle, Offset: 7, Size: 1}, []byte{6}); st != fuse.OK || fh.sseStage.partial == nil {
				t.Fatalf("partial edit: %v", st)
			}
			g.mu.Lock()
			peer(g)
			g.mu.Unlock()
			path := fh.FullPath()
			dir, _ := wfs.inodeToPath.GetInode(util.FullPath("/buckets/b/pvc1"))
			if st := wfs.Unlink(nil, &fuse.InHeader{NodeId: dir}, "peer"); st != fuse.OK || f.stored(path) != nil || !fh.isDeleted {
				t.Fatalf("unlink: %v", st)
			}
		})
	}
}

// A truncate to zero needs none of the clean bytes, even when GET fails.
func TestIncrementalSSES3TruncateToZeroSkipsRead(t *testing.T) {
	wfs, f, g, fh, header, handle := openIncrementalSSES3(t)
	if _, st := wfs.Write(nil, &fuse.WriteIn{InHeader: header, Fh: handle, Offset: 128 << 10, Size: 3}, []byte("abc")); st != fuse.OK || fh.sseStage.partial == nil {
		t.Fatalf("append: %v", st)
	}
	g.mu.Lock()
	delete(g.objects, "/b/pvc1/peer")
	g.mu.Unlock()
	gets := g.getCalls.Load()
	req := &fuse.SetAttrIn{}
	req.NodeId, req.Fh, req.Valid, req.Size = header.NodeId, handle, fuse.FATTR_SIZE|fuse.FATTR_FH, 0
	if st := wfs.SetAttr(nil, req, &fuse.AttrOut{}); st != fuse.OK || g.getCalls.Load() != gets {
		t.Fatalf("truncate: %v, GET=%d", st, g.getCalls.Load()-gets)
	}
	if got := f.stored(fh.FullPath()); got == nil || got.Attributes.FileSize != 0 {
		t.Fatal("truncate not published")
	}
}

// A refused directory-over-file rename must not fetch the target's clean bytes.
func TestIncrementalSSES3DirectoryOverStagedFileKeepsStage(t *testing.T) {
	wfs, f, g, fh, header, handle := openIncrementalSSES3(t)
	if _, st := wfs.Write(nil, &fuse.WriteIn{InHeader: header, Fh: handle, Offset: 7, Size: 1}, []byte{6}); st != fuse.OK || fh.sseStage.partial == nil {
		t.Fatalf("partial edit: %v", st)
	}
	sub := &filer_pb.Entry{Name: "dir", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755), Inode: 903, Crtime: 10}}
	f.put("/buckets/b/pvc1/dir", sub)
	if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/buckets/b/pvc1", sub), 1); err != nil {
		t.Fatal(err)
	}
	dir, _ := wfs.inodeToPath.GetInode(util.FullPath("/buckets/b/pvc1"))
	gets := g.getCalls.Load()
	if st := renameWithFlags(wfs, dir, "dir", "peer", 0); st != fuse.ENOTDIR {
		t.Fatalf("rename = %v, want ENOTDIR", st)
	}
	if g.getCalls.Load() != gets || fh.sseStage.partial == nil || fh.isDeleted {
		t.Fatalf("refused rename fetched %d ranges, partial=%v, deleted=%v", g.getCalls.Load()-gets, fh.sseStage.partial != nil, fh.isDeleted)
	}
}
