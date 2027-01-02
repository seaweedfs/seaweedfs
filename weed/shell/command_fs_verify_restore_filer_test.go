package shell

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	syncatomic "sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"go.uber.org/atomic"
	"google.golang.org/protobuf/proto"
)

// GetFilerConfiguration answers for the filer of the cluster being verified.
func (s *restoreTestFiler) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	return &filer_pb.GetFilerConfigurationResponse{Signature: 1}, nil
}

// copyTestFiler is the filer of the cluster filer.sync copies to: it serves
// the copied entries over gRPC, and their chunks through proxy.
type copyTestFiler struct {
	stubFilerServer
	signature int32
	proxy     *copyTestProxy
	lookups   syncatomic.Int64 // aligned on 32-bit too
}

func (s *copyTestFiler) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	return &filer_pb.GetFilerConfigurationResponse{Signature: s.signature}, nil
}

func (s *copyTestFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	s.lookups.Add(1)
	return s.stubFilerServer.LookupDirectoryEntry(ctx, req)
}

// startCopyTestFiler serves other and returns its address: the HTTP port of
// its chunk proxy and the gRPC port of the filer.
func startCopyTestFiler(t *testing.T, other *copyTestFiler) pb.ServerAddress {
	t.Helper()
	otherEnv, _, cleanup := newFsVerifyTestCommandEnv(t, other, &fsVerifyTestVolumeServer{})
	t.Cleanup(cleanup)
	grpcPort := string(otherEnv.option.FilerAddress)[strings.LastIndex(string(otherEnv.option.FilerAddress), ".")+1:]
	return pb.ServerAddress(other.proxy.address + "." + grpcPort)
}

// copyTestProxy is the other filer's chunk proxy with the volume servers
// behind it: it serves needles by file id, a needle under another cookie not
// found, and a gzipped needle passed through to a client that accepts gzip.
type copyTestProxy struct {
	address  string
	mu       sync.Mutex
	needles  map[[2]uint64]copyTestNeedle
	down     map[uint32]bool
	failures int
	requests int
	// needleReads counts the requests that ask for a needle as stored
	needleReads int
}

type copyTestNeedle struct {
	cookie  uint32
	data    []byte
	gzipped bool
}

func startCopyTestProxy(t *testing.T, needles map[[2]uint64]copyTestNeedle) *copyTestProxy {
	t.Helper()
	p := &copyTestProxy{needles: needles, down: map[uint32]bool{}}
	server := httptest.NewServer(http.HandlerFunc(p.serve))
	t.Cleanup(server.Close)
	p.address = strings.TrimPrefix(server.URL, "http://")
	return p
}

func (p *copyTestProxy) serve(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	defer p.mu.Unlock()
	fileId := r.URL.Query().Get(util_http.ProxyChunkIdParam)
	if r.URL.Path != "/" || fileId == "" {
		http.Error(w, "not a chunk proxy request", http.StatusBadRequest)
		return
	}
	p.requests++
	if r.URL.Query().Get("cm") == "false" {
		p.needleReads++
	}
	fid, err := needle.ParseFileIdFromString(fileId)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if p.failures > 0 || p.down[uint32(fid.VolumeId)] {
		p.failures--
		http.Error(w, "volume server unreachable", http.StatusInternalServerError)
		return
	}
	n, found := p.needles[[2]uint64{uint64(fid.VolumeId), uint64(fid.Key)}]
	if !found || n.cookie != uint32(fid.Cookie) {
		http.NotFound(w, r)
		return
	}
	data := n.data
	if n.gzipped {
		if strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
			w.Header().Set("Content-Encoding", "gzip")
		} else if data, err = util.DecompressData(n.data); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
	}
	w.Write(data)
}

func (p *copyTestProxy) counts() (requests, needleReads int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.requests, p.needleReads
}

// update changes what the proxy serves.
func (p *copyTestProxy) update(change func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	change()
}

// newFilerRestoreTestCommand verifies against filer and restores from the
// copies other holds, opened for the bucket directory.
func newFilerRestoreTestCommand(t *testing.T, filer *restoreTestFiler, other *copyTestFiler) (*commandFsVerify, *bytes.Buffer, *[]restoreTestUpload) {
	t.Helper()
	c, output, uploads := newRepairTestCommand(t, filer)
	source, err := openFilerCopySource(c.env, startCopyTestFiler(t, other), "/buckets/backup-bucket", "")
	if err != nil {
		t.Fatal(err)
	}
	c.restore = source
	// defense in depth: the flag is refused with this source, and nothing it
	// reports may let an entry be pruned
	prune := true
	c.pruneEntries = &prune
	return c, output, uploads
}

// filerCopyTest is a lost chunk's entry in one cluster and the other cluster
// holding the filer.sync copies, on volume 7.
type filerCopyTest struct {
	data, other, gzipped []byte
	path                 util.FullPath
	attr                 *filer_pb.FuseAttributes
	extended             map[string][]byte
	lost                 *filer_pb.FileChunk
	proxy                *copyTestProxy
}

func newFilerCopyTest(t *testing.T) *filerCopyTest {
	t.Helper()
	data := []byte("bytes of a lost server, copied by filer.sync")
	gzipped, err := util.GzipData(data)
	if err != nil {
		t.Fatal(err)
	}
	ft := &filerCopyTest{
		data:     data,
		other:    bytes.ToUpper(data),
		gzipped:  gzipped,
		path:     util.NewFullPath("/buckets/backup-bucket/file.versions", "v_0123456789abcdef"),
		attr:     &filer_pb.FuseAttributes{Mtime: time.Now().Add(-time.Hour).Unix()},
		extended: map[string][]byte{"X-Amz-Object-Lock-Mode": []byte("COMPLIANCE"), s3_constants.ExtVersionIdKey: []byte("0123456789abcdef")},
	}
	ft.lost = testChunk(14, 1, 0x11, 0, len(ft.data), etagOf(ft.data))
	ft.proxy = startCopyTestProxy(t, map[[2]uint64]copyTestNeedle{
		{7, 101}: {cookie: 0x71, data: ft.data},
		{7, 102}: {cookie: 0x72, data: ft.other},
		{7, 103}: {cookie: 0x73, data: ft.data[:10]},
		{7, 104}: {cookie: 0x74, data: ft.gzipped, gzipped: true},
	})
	return ft
}

// syncedCopy is the chunk filer.sync stores for chunk: same range and ETag
// under the file id vid,key,cookie, naming chunk's as its source.
func syncedCopy(chunk *filer_pb.FileChunk, vid uint32, key uint64, cookie uint32) *filer_pb.FileChunk {
	copied := testChunk(vid, key, cookie, chunk.Offset, int(chunk.Size), chunk.ETag)
	copied.IsCompressed = chunk.IsCompressed
	copied.SourceFid = proto.Clone(chunk.Fid).(*filer_pb.FileId)
	return copied
}

// filers returns this cluster's filer holding chunks at the test path, and
// the other cluster's holding copies there, unless copies is nil.
func (ft *filerCopyTest) filers(chunks, copies []*filer_pb.FileChunk) (*restoreTestFiler, *copyTestFiler) {
	entry := &filer_pb.Entry{Name: ft.path.Name(), Attributes: proto.Clone(ft.attr).(*filer_pb.FuseAttributes), Chunks: chunks, Extended: ft.extended}
	filer := &restoreTestFiler{stubFilerServer: stubFilerServer{entries: map[string]*filer_pb.Entry{string(ft.path): entry}}}
	other := &copyTestFiler{signature: 2, proxy: ft.proxy, stubFilerServer: stubFilerServer{
		entries: map[string]*filer_pb.Entry{"/buckets/backup-bucket": {Name: "backup-bucket", IsDirectory: true}},
	}}
	if copies != nil {
		other.entries[string(ft.path)] = &filer_pb.Entry{Name: ft.path.Name(), Attributes: proto.Clone(ft.attr).(*filer_pb.FuseAttributes), Chunks: copies, Extended: ft.extended}
	}
	return filer, other
}

// repair runs the repair of the entry holding chunks, all of them missing,
// and checks that nothing was pruned.
func (ft *filerCopyTest) repair(t *testing.T, cmd *commandFsVerify, filer *restoreTestFiler, chunks []*filer_pb.FileChunk) fsVerifyCounts {
	t.Helper()
	var counts fsVerifyCounts
	cmd.repairEntry(ft.path, ft.attr, chunks, chunks, false, &counts)
	if counts.pruned != 0 || len(filer.deleted) != 0 {
		t.Fatalf("counts=%+v deleted=%v, want nothing pruned", counts, filer.deleted)
	}
	return counts
}

// A chunk whose volume left the topology with its server, and of which no
// volume file is left, is restored from the filer.sync copy in the other
// cluster, read once and without expanding a volume-level manifest. The
// restored chunk names the copy as its source.
func TestFsVerifyRestoreFromFilerCopyOnVolumeGoneFromTopology(t *testing.T) {
	ft := newFilerCopyTest(t)
	notCopied := testChunk(14, 2, 0x22, int64(len(ft.data)), 10, "")
	for _, c := range []struct {
		name     string
		chunks   []*filer_pb.FileChunk
		restored uint64
	}{
		{"copied by filer.sync", []*filer_pb.FileChunk{ft.lost}, 1},
		{"not copied", []*filer_pb.FileChunk{notCopied}, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			filer, other := ft.filers(c.chunks, []*filer_pb.FileChunk{syncedCopy(ft.lost, 7, 101, 0x71)})
			cmd, output, uploads := newFilerRestoreTestCommand(t, filer, other)
			requests, needleReads := ft.proxy.counts()

			verified, missing, unknownVolume := cmd.verifyEntry(string(ft.path), c.chunks, atomic.NewUint64(0), &sync.WaitGroup{})
			if verified || len(missing) != len(c.chunks) || !unknownVolume {
				t.Fatalf("verified=%v missing=%d unknownVolume=%v, want every chunk missing on an unknown volume", verified, len(missing), unknownVolume)
			}
			var counts fsVerifyCounts
			cmd.repairEntry(ft.path, ft.attr, c.chunks, missing, unknownVolume, &counts)
			if counts.restored != c.restored || len(*uploads) != int(c.restored) || len(filer.deleted) != 0 {
				t.Fatalf("counts=%+v uploads=%d deleted=%v, want %d restored and nothing pruned\n%s", counts, len(*uploads), filer.deleted, c.restored, output)
			}
			afterRequests, afterNeedleReads := ft.proxy.counts()
			if afterRequests-requests != int(c.restored) || afterNeedleReads-needleReads != int(c.restored) {
				t.Errorf("%d requests to the proxy, %d with cm=false, want %d of both", afterRequests-requests, afterNeedleReads-needleReads, c.restored)
			}
			if c.restored == 0 {
				if line := "not restorable " + string(ft.path) + " chunk " + notCopied.GetFileIdString() + ": the entry at this path on "; !strings.Contains(output.String(), line) {
					t.Errorf("output lacks %q:\n%s", line, output)
				}
				return
			}
			// the collection is left to the filer, as for any write to the path
			if u := (*uploads)[0]; !bytes.Equal(u.data, ft.data) || u.gzipped || u.collection != "" {
				t.Errorf("upload %+v, want the copy's bytes without a collection", u)
			}
			restored := filer.entries[string(ft.path)]
			want := proto.Clone(ft.lost).(*filer_pb.FileChunk)
			want.Fid, want.FileId = &filer_pb.FileId{VolumeId: 9, FileKey: 101, Cookie: 0xabcd}, ""
			want.SourceFid = &filer_pb.FileId{VolumeId: 7, FileKey: 101, Cookie: 0x71}
			got := proto.Clone(restored.Chunks[0]).(*filer_pb.FileChunk)
			got.FileId = ""
			if !proto.Equal(got, want) {
				t.Errorf("chunk = %v, want %v", got, want)
			}
			// object lock, retention and version id stay as they were
			if !proto.Equal(&filer_pb.Entry{Extended: restored.Extended}, &filer_pb.Entry{Extended: ft.extended}) || !proto.Equal(restored.Attributes, ft.attr) {
				t.Errorf("entry metadata changed: %v", restored)
			}
			if line := "restored " + string(ft.path) + " chunk " + ft.lost.GetFileIdString() + " -> " + needle.NewFileId(9, 101, 0xabcd).String() + " from copy " + needle.NewFileId(7, 101, 0x71).String() + ", found by " + foundBySourceFid; !strings.Contains(output.String(), line) {
				t.Errorf("output lacks %q:\n%s", line, output)
			}
		})
	}
}

// The copy is the chunk whose source file id is the lost one; a chunk of the
// same offset and size is never taken without an ETag that names the
// content. An entry the other filer lacks, or holds without a copy, is kept,
// as filer.sync may lag behind.
func TestFsVerifyRestoreFromFilerCopyBySourceFid(t *testing.T) {
	ft := newFilerCopyTest(t)
	// no ETag: only the source file id tells the copy from the other chunk
	lost := testChunk(14, 1, 0x11, 0, len(ft.data), "")
	sameRange := testChunk(7, 102, 0x72, 0, len(ft.data), "")
	for _, c := range []struct {
		name     string
		copies   []*filer_pb.FileChunk
		restored bool
		line     string
	}{
		{"copy beside a chunk of the same range", []*filer_pb.FileChunk{sameRange, syncedCopy(lost, 7, 101, 0x71)}, true, "restored "},
		{"only a chunk of the same range", []*filer_pb.FileChunk{sameRange}, false, "holds no copy of it"},
		{"no entry at the path", nil, false, "no entry at this path on "},
	} {
		t.Run(c.name, func(t *testing.T) {
			chunks := []*filer_pb.FileChunk{lost}
			filer, other := ft.filers(chunks, c.copies)
			cmd, output, uploads := newFilerRestoreTestCommand(t, filer, other)

			counts := ft.repair(t, cmd, filer, chunks)
			if (counts.restored == 1) != c.restored || !strings.Contains(output.String(), c.line) {
				t.Fatalf("counts=%+v, want restored=%v and %q\n%s", counts, c.restored, c.line, output)
			}
			if c.restored {
				if len(*uploads) != 1 || !bytes.Equal((*uploads)[0].data, ft.data) {
					t.Fatalf("uploads %+v, want the bytes of the copy", *uploads)
				}
				return
			}
			if len(*uploads) != 0 || len(filer.updates) != 0 {
				t.Fatalf("uploads=%d updates=%d, want the entry kept as it is\n%s", len(*uploads), len(filer.updates), output)
			}
		})
	}
}

// filer.sync copies both ways: an entry written in the other cluster and
// copied here holds chunks whose source file ids are the other cluster's
// file ids. A lost one is restored from the chunk it was copied from, which
// stays its source, also when that chunk was repointed there since.
func TestFsVerifyRestoreFromFilerCopyTheChunkWasCopiedFrom(t *testing.T) {
	ft := newFilerCopyTest(t)
	ft.proxy.update(func() { ft.proxy.needles[[2]uint64{7, 105}] = copyTestNeedle{cookie: 0x75, data: ft.data} })
	original := testChunk(7, 101, 0x71, 0, len(ft.data), etagOf(ft.data))
	lost := syncedCopy(original, 14, 1, 0x11)
	for _, c := range []struct {
		name     string
		copies   []*filer_pb.FileChunk
		restored uint64
		line     string
	}{
		{"original in the other cluster", []*filer_pb.FileChunk{original}, 1, "found by " + foundBySourceFid},
		{"original repointed in the other cluster", []*filer_pb.FileChunk{testChunk(7, 105, 0x75, 0, len(ft.data), etagOf(ft.data))}, 1, "found by " + foundByPosition},
		{"original no longer in the entry", []*filer_pb.FileChunk{testChunk(7, 102, 0x72, 0, len(ft.data), etagOf(ft.other))}, 0, "holds no copy of it"},
	} {
		t.Run(c.name, func(t *testing.T) {
			chunks := []*filer_pb.FileChunk{lost}
			filer, other := ft.filers(chunks, c.copies)
			cmd, output, uploads := newFilerRestoreTestCommand(t, filer, other)

			counts := ft.repair(t, cmd, filer, chunks)
			if counts.restored != c.restored || len(*uploads) != int(c.restored) || !strings.Contains(output.String(), c.line) {
				t.Fatalf("counts=%+v uploads=%d, want %d restored and %q\n%s", counts, len(*uploads), c.restored, c.line, output)
			}
			if c.restored == 1 && !bytes.Equal((*uploads)[0].data, ft.data) {
				t.Errorf("upload %+v, want the original's bytes", (*uploads)[0])
			}
			if got := filer.entries[string(ft.path)].Chunks[0]; !proto.Equal(sourceFidOf(got), original.Fid) {
				t.Errorf("source file id %v, want the original's %v", sourceFidOf(got), original.Fid)
			}
		})
	}
}

// repointedCopy is a copy of chunk that is not linked to it: it names an
// earlier file id as its source, as after chunk was repointed.
func repointedCopy(chunk *filer_pb.FileChunk, vid uint32, key uint64, cookie uint32) *filer_pb.FileChunk {
	copied := syncedCopy(chunk, vid, key, cookie)
	copied.SourceFid = &filer_pb.FileId{VolumeId: 6, FileKey: key, Cookie: 0x66}
	return copied
}

// A chunk no source file id links is restored from the one chunk of the
// copied entry of the same version with its offset, size and ETag, which
// becomes its source. Several such chunks, none, another version, or a chunk
// without an ETag that names the content keep the entry, and nothing is read.
// The bytes read are checked as for a copy found by source file id.
func TestFsVerifyRestoreFromFilerCopyByPosition(t *testing.T) {
	ft := newFilerCopyTest(t)
	ft.proxy.update(func() { ft.proxy.needles[[2]uint64{7, 105}] = copyTestNeedle{cookie: 0x75, data: ft.data} })
	otherEtag := repointedCopy(ft.lost, 7, 101, 0x71)
	otherEtag.ETag = etagOf(ft.other)
	otherSize := repointedCopy(ft.lost, 7, 101, 0x71)
	otherSize.Size--
	otherOffset := repointedCopy(ft.lost, 7, 101, 0x71)
	otherOffset.Offset++
	compressed := repointedCopy(ft.lost, 7, 101, 0x71)
	compressed.IsCompressed = true
	noEtag := testChunk(14, 1, 0x11, 0, len(ft.data), "")
	for _, c := range []struct {
		name   string
		lost   *filer_pb.FileChunk
		copies []*filer_pb.FileChunk
		// extended replaces the copied entry's extended attributes
		extended map[string][]byte
		reason   string
		reads    int
	}{
		{"one chunk at the position", ft.lost, []*filer_pb.FileChunk{repointedCopy(ft.lost, 7, 101, 0x71), testChunk(7, 102, 0x72, int64(len(ft.data)), 10, "")}, nil, "", 1},
		{"ambiguous", ft.lost, []*filer_pb.FileChunk{repointedCopy(ft.lost, 7, 101, 0x71), repointedCopy(ft.lost, 7, 105, 0x75)}, nil, "2 chunks of its offset, size and ETag: ambiguous", 0},
		{"no entry at the path", ft.lost, nil, nil, "no entry at this path on ", 0},
		{"another version", ft.lost, []*filer_pb.FileChunk{repointedCopy(ft.lost, 7, 101, 0x71)}, map[string][]byte{s3_constants.ExtVersionIdKey: []byte("fedcba9876543210")}, `is another version: version id "fedcba9876543210", want "0123456789abcdef"`, 0},
		{"copy without version id", ft.lost, []*filer_pb.FileChunk{repointedCopy(ft.lost, 7, 101, 0x71)}, map[string][]byte{}, `is another version: version id "", want "0123456789abcdef"`, 0},
		{"another etag", ft.lost, []*filer_pb.FileChunk{otherEtag}, nil, "no chunk of its offset, size and ETag", 0},
		{"another size", ft.lost, []*filer_pb.FileChunk{otherSize}, nil, "no chunk of its offset, size and ETag", 0},
		{"another offset", ft.lost, []*filer_pb.FileChunk{otherOffset}, nil, "no chunk of its offset, size and ETag", 0},
		{"no etag that names the content", noEtag, []*filer_pb.FileChunk{repointedCopy(noEtag, 7, 101, 0x71)}, nil, "no ETag that names its content", 0},
		{"compression differs", ft.lost, []*filer_pb.FileChunk{compressed}, nil, "differs, entry kept, check: compressed true", 0},
		{"content differs", ft.lost, []*filer_pb.FileChunk{repointedCopy(ft.lost, 7, 102, 0x72)}, nil, "differs, entry kept, check: content does not match chunk etag", 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			chunks := []*filer_pb.FileChunk{c.lost}
			filer, other := ft.filers(chunks, c.copies)
			if copied := other.entries[string(ft.path)]; copied != nil && c.extended != nil {
				copied.Extended = c.extended
			}
			cmd, output, uploads := newFilerRestoreTestCommand(t, filer, other)
			_, before := ft.proxy.counts()

			counts := ft.repair(t, cmd, filer, chunks)
			if _, after := ft.proxy.counts(); after-before != c.reads {
				t.Errorf("%d needle reads, want %d", after-before, c.reads)
			}
			if c.reason != "" {
				if counts.restored != 0 || len(*uploads) != 0 || len(filer.updates) != 0 {
					t.Fatalf("counts=%+v uploads=%d updates=%d, want the entry kept as it is\n%s", counts, len(*uploads), len(filer.updates), output)
				}
				if line := string(ft.path) + " chunk " + c.lost.GetFileIdString() + ": "; !strings.Contains(output.String(), line) || !strings.Contains(output.String(), c.reason) {
					t.Errorf("output lacks %q and %q:\n%s", line, c.reason, output)
				}
				return
			}
			if counts.restored != 1 || len(*uploads) != 1 || !bytes.Equal((*uploads)[0].data, ft.data) {
				t.Fatalf("counts=%+v uploads=%d, want the copy's bytes restored\n%s", counts, len(*uploads), output)
			}
			if got := filer.entries[string(ft.path)].Chunks[0]; !proto.Equal(sourceFidOf(got), c.copies[0].Fid) {
				t.Errorf("source file id %v, want the copy's %v", sourceFidOf(got), c.copies[0].Fid)
			}
			if line := " from copy " + c.copies[0].GetFileIdString() + ", found by " + foundByPosition; !strings.Contains(output.String(), line) {
				t.Errorf("output lacks %q:\n%s", line, output)
			}
		})
	}
}

// An SSE chunk is restored from a copy linked by source file id as before,
// but never by position: its stored bytes are encrypted, so the ETag cannot
// prove the match once they are read.
func TestFsVerifyRestoreFromFilerSSEChunkOnlyBySourceFid(t *testing.T) {
	ft := newFilerCopyTest(t)
	lost := testChunk(14, 1, 0x11, 0, len(ft.data), etagOf(ft.data))
	lost.SseType, lost.SseMetadata = filer_pb.SSEType_SSE_S3, []byte("per-chunk key and iv")
	withSse := func(copied *filer_pb.FileChunk) *filer_pb.FileChunk {
		copied.SseType, copied.SseMetadata = lost.SseType, lost.SseMetadata
		return copied
	}
	for _, c := range []struct {
		name   string
		copied *filer_pb.FileChunk
		line   string
		reads  int
	}{
		{"by source file id", withSse(syncedCopy(lost, 7, 101, 0x71)), ", found by " + foundBySourceFid, 1},
		{"by position", withSse(repointedCopy(lost, 7, 101, 0x71)), "not restorable " + string(ft.path) + " chunk " + lost.GetFileIdString() + ": SSE chunk, copy cannot be proven by position", 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			chunks := []*filer_pb.FileChunk{lost}
			filer, other := ft.filers(chunks, []*filer_pb.FileChunk{c.copied})
			cmd, output, uploads := newFilerRestoreTestCommand(t, filer, other)
			_, before := ft.proxy.counts()

			ft.repair(t, cmd, filer, chunks)
			if _, after := ft.proxy.counts(); after-before != c.reads || len(*uploads) != c.reads || !strings.Contains(output.String(), c.line) {
				t.Fatalf("%d needle reads, %d uploads, want %d of both and %q\n%s", after-before, len(*uploads), c.reads, c.line, output)
			}
		})
	}
}

// A copy found by source file id is taken before one found by position, also
// when it differs from the chunk: the chunk at the same position is not read.
func TestFsVerifyRestoreFromFilerSourceFidBeforePosition(t *testing.T) {
	ft := newFilerCopyTest(t)
	ft.proxy.update(func() { ft.proxy.needles[[2]uint64{7, 105}] = copyTestNeedle{cookie: 0x75, data: ft.data} })
	atPosition := repointedCopy(ft.lost, 7, 105, 0x75)
	otherEtag := syncedCopy(ft.lost, 7, 101, 0x71)
	otherEtag.ETag = etagOf(ft.other)
	for _, c := range []struct {
		name     string
		bySource *filer_pb.FileChunk
		line     string
	}{
		{"both find a copy", syncedCopy(ft.lost, 7, 101, 0x71), " from copy " + needle.NewFileId(7, 101, 0x71).String() + ", found by " + foundBySourceFid},
		{"the copy by source file id differs", otherEtag, "differs, entry kept, check: etag"},
	} {
		t.Run(c.name, func(t *testing.T) {
			chunks := []*filer_pb.FileChunk{ft.lost}
			filer, other := ft.filers(chunks, []*filer_pb.FileChunk{atPosition, c.bySource})
			cmd, output, uploads := newFilerRestoreTestCommand(t, filer, other)

			ft.repair(t, cmd, filer, chunks)
			if !strings.Contains(output.String(), c.line) || strings.Contains(output.String(), atPosition.GetFileIdString()) {
				t.Fatalf("output lacks %q, or names the chunk at the same position:\n%s", c.line, output)
			}
			if restored := len(*uploads) == 1; restored != (c.bySource.ETag == ft.lost.ETag) {
				t.Fatalf("uploads=%d\n%s", len(*uploads), output)
			}
		})
	}
}

// A chunk repointed in this cluster, for example by an earlier fs.verify
// -restoreFrom, is not linked to a copy that names the earlier file id as its
// source. The lost chunk is restored from it by position, and names it as its
// source, so a second loss finds it by source file id.
func TestFsVerifyRestoreFromFilerCopyOfARepointedChunk(t *testing.T) {
	ft := newFilerCopyTest(t)
	earlier := testChunk(6, 0x10000b, 0x8891375e, 0, len(ft.data), etagOf(ft.data))
	copied := syncedCopy(earlier, 7, 101, 0x71)
	// the earlier restore repointed the chunk and kept everything else
	repointed := withFileId(earlier, needle.NewFileId(14, 0x130084c, 0x305b1003).String())
	filer, other := ft.filers([]*filer_pb.FileChunk{repointed}, []*filer_pb.FileChunk{copied})
	cmd, output, uploads := newFilerRestoreTestCommand(t, filer, other)

	for loss, foundBy := range []string{foundByPosition, foundBySourceFid} {
		chunks := filer.entries[string(ft.path)].Chunks
		lost := chunks[0].GetFileIdString()
		counts := ft.repair(t, cmd, filer, chunks)
		if counts.restored != 1 || len(*uploads) != loss+1 || !bytes.Equal((*uploads)[loss].data, ft.data) {
			t.Fatalf("loss %d: counts=%+v uploads=%d, want the copy's bytes restored\n%s", loss+1, counts, len(*uploads), output)
		}
		if line := "restored " + string(ft.path) + " chunk " + lost + " -> " + needle.NewFileId(9, uint64(101+loss), 0xabcd).String() + " from copy " + copied.GetFileIdString() + ", found by " + foundBy; !strings.Contains(output.String(), line) {
			t.Fatalf("loss %d: output lacks %q:\n%s", loss+1, line, output)
		}
		if got := filer.entries[string(ft.path)].Chunks[0]; !proto.Equal(sourceFidOf(got), copied.Fid) {
			t.Fatalf("loss %d: source file id %v, want the copy's %v", loss+1, sourceFidOf(got), copied.Fid)
		}
	}
}

// The copied entry is at the same place under the directory that holds the
// copy of the verified one, as filer.sync maps -a.path to -b.path.
func TestFsVerifyRestoreFromFilerCopyUnderAnotherDirectory(t *testing.T) {
	ft := newFilerCopyTest(t)
	copyPath := "/backup/backup-bucket/file.versions/v_0123456789abcdef"
	for _, c := range []struct {
		name     string
		copied   *filer_pb.FileChunk
		restored bool
		line     string
	}{
		{"by source file id", syncedCopy(ft.lost, 7, 101, 0x71), true, ", found by " + foundBySourceFid},
		{"by position", repointedCopy(ft.lost, 7, 101, 0x71), true, ", found by " + foundByPosition},
		{"no entry there", nil, false, "no entry at " + copyPath + " on "},
	} {
		t.Run(c.name, func(t *testing.T) {
			chunks := []*filer_pb.FileChunk{ft.lost}
			filer, other := ft.filers(chunks, nil)
			other.entries["/backup/backup-bucket"] = &filer_pb.Entry{Name: "backup-bucket", IsDirectory: true}
			if c.copied != nil {
				other.entries[copyPath] = &filer_pb.Entry{Name: ft.path.Name(), Attributes: proto.Clone(ft.attr).(*filer_pb.FuseAttributes), Chunks: []*filer_pb.FileChunk{c.copied}, Extended: ft.extended}
			}
			cmd, output, uploads := newRepairTestCommand(t, filer)
			source, err := openFilerCopySource(cmd.env, startCopyTestFiler(t, other), "/buckets/backup-bucket/", "/backup/backup-bucket")
			if err != nil {
				t.Fatal(err)
			}
			cmd.restore = source
			prune := true
			cmd.pruneEntries = &prune

			ft.repair(t, cmd, filer, chunks)
			if (len(*uploads) == 1) != c.restored || !strings.Contains(output.String(), c.line) {
				t.Fatalf("uploads=%d, want restored=%v and %q\n%s", len(*uploads), c.restored, c.line, output)
			}
		})
	}

	t.Run("paths", func(t *testing.T) {
		for _, c := range []struct {
			verified, copyDir, path, want string
		}{
			{"/buckets/backup-bucket", "/backup/backup-bucket", "/buckets/backup-bucket/a/b", "/backup/backup-bucket/a/b"},
			{"/", "/backup", "/buckets/b/f", "/backup/buckets/b/f"},
			{"/buckets", "/", "/buckets/b/f", "/b/f"},
			{"/buckets/b", "/buckets/b", "/buckets/b/f", "/buckets/b/f"},
			{"/buckets/b", "/backup/b", "/buckets/bb/f", ""},
		} {
			s := &filerCopySource{verifiedDir: strings.TrimRight(c.verified, "/"), copyDir: strings.TrimRight(c.copyDir, "/")}
			got, err := s.copyPath(util.FullPath(c.path))
			if string(got) != c.want || (c.want == "") != (err != nil) {
				t.Errorf("%s under %s copied to %s: got %q, %v, want %q", c.path, c.verified, c.copyDir, got, err, c.want)
			}
		}
	})
}

// A copy whose recorded fields or content differ from the lost chunk, or that
// is not found under its file id, is not restored, and its entry is kept for
// a check: the copy may as well be the one that is wrong.
func TestFsVerifyRestoreFromFilerCopyThatDiffersKeepsTheEntry(t *testing.T) {
	ft := newFilerCopyTest(t)
	otherEtag := syncedCopy(ft.lost, 7, 101, 0x71)
	otherEtag.ETag = etagOf(ft.other)
	compressed := syncedCopy(ft.lost, 7, 101, 0x71)
	compressed.IsCompressed = true
	for _, c := range []struct {
		name   string
		copied *filer_pb.FileChunk
		reason string
	}{
		{"etag differs", otherEtag, "differs, entry kept, check: etag"},
		{"compression differs", compressed, "differs, entry kept, check: compressed true"},
		{"needle cookie differs", syncedCopy(ft.lost, 7, 101, 0x99), "404 Not Found"},
		{"needle shorter than the chunk", syncedCopy(ft.lost, 7, 103, 0x73), "differs, entry kept, check: needle holds 10 bytes, chunk needs"},
		{"needle content differs", syncedCopy(ft.lost, 7, 102, 0x72), "differs, entry kept, check: content does not match chunk etag"},
	} {
		t.Run(c.name, func(t *testing.T) {
			chunks := []*filer_pb.FileChunk{ft.lost}
			filer, other := ft.filers(chunks, []*filer_pb.FileChunk{c.copied})
			cmd, output, uploads := newFilerRestoreTestCommand(t, filer, other)

			counts := ft.repair(t, cmd, filer, chunks)
			if counts.restored != 0 || len(*uploads) != 0 || len(filer.updates) != 0 {
				t.Fatalf("counts=%+v uploads=%d updates=%d, want nothing restored\n%s", counts, len(*uploads), len(filer.updates), output)
			}
			if line := string(ft.path) + " chunk " + ft.lost.GetFileIdString() + ": copy "; !strings.Contains(output.String(), line) || !strings.Contains(output.String(), c.reason) {
				t.Errorf("output lacks %q and %q:\n%s", line, c.reason, output)
			}
			if _, _, err := cmd.restore.(*filerCopySource).readCopy(ft.path, ft.lost); !restoreSourceMayHold(err) {
				t.Errorf("readCopy: got %v, want a may-hold error", err)
			}
		})
	}
}

// A cipher key or SSE fields on one side only, or other SSE metadata, make
// the copy differ: the entry is kept and nothing is read.
func TestFsVerifyRestoreFromFilerCopyEncryptedOnOneSide(t *testing.T) {
	ft := newFilerCopyTest(t)
	sseLost := proto.Clone(ft.lost).(*filer_pb.FileChunk)
	sseLost.SseType, sseLost.SseMetadata = filer_pb.SSEType_SSE_S3, []byte("key and iv")
	cipherCopy := syncedCopy(ft.lost, 7, 101, 0x71)
	cipherCopy.CipherKey = []byte("0123456789abcdef0123456789abcdef")
	sseCopy := syncedCopy(ft.lost, 7, 101, 0x71)
	sseCopy.SseType = filer_pb.SSEType_SSE_S3
	otherMetadata := syncedCopy(sseLost, 7, 101, 0x71)
	otherMetadata.SseType, otherMetadata.SseMetadata = sseLost.SseType, []byte("other key and iv")
	for _, c := range []struct {
		name   string
		lost   *filer_pb.FileChunk
		copied *filer_pb.FileChunk
		reason string
	}{
		{"cipher key only on the copy", ft.lost, cipherCopy, "differs, entry kept, check: another cipher key"},
		{"SSE only on the copy", ft.lost, sseCopy, "differs, entry kept, check: other SSE metadata"},
		{"SSE only on the chunk", sseLost, syncedCopy(sseLost, 7, 101, 0x71), "differs, entry kept, check: other SSE metadata"},
		{"other SSE metadata", sseLost, otherMetadata, "differs, entry kept, check: other SSE metadata"},
	} {
		t.Run(c.name, func(t *testing.T) {
			chunks := []*filer_pb.FileChunk{c.lost}
			filer, other := ft.filers(chunks, []*filer_pb.FileChunk{c.copied})
			cmd, output, uploads := newFilerRestoreTestCommand(t, filer, other)
			_, before := ft.proxy.counts()

			ft.repair(t, cmd, filer, chunks)
			_, after := ft.proxy.counts()
			if after != before || len(*uploads) != 0 || !strings.Contains(output.String(), c.reason) {
				t.Fatalf("%d needle reads, %d uploads, want none and %q\n%s", after-before, len(*uploads), c.reason, output)
			}
		})
	}
}

// Several copies linked by source file id that all differ are all named.
func TestFsVerifyRestoreFromFilerNamesEveryCopyThatDiffers(t *testing.T) {
	ft := newFilerCopyTest(t)
	otherEtag := syncedCopy(ft.lost, 7, 101, 0x71)
	otherEtag.ETag = etagOf(ft.other)
	compressed := syncedCopy(ft.lost, 7, 105, 0x75)
	compressed.IsCompressed = true
	chunks := []*filer_pb.FileChunk{ft.lost}
	filer, other := ft.filers(chunks, []*filer_pb.FileChunk{otherEtag, compressed})
	cmd, output, uploads := newFilerRestoreTestCommand(t, filer, other)

	ft.repair(t, cmd, filer, chunks)
	for _, part := range []string{
		"2 copies differ, entry kept, check: ",
		"copy " + otherEtag.GetFileIdString() + ": etag ",
		"copy " + compressed.GetFileIdString() + ": compressed true",
	} {
		if len(*uploads) != 0 || !strings.Contains(output.String(), part) {
			t.Errorf("uploads=%d, want none and %q\n%s", len(*uploads), part, output)
		}
	}
}

// A chunk manifest, whose copy filer.sync rewrote, an encrypted chunk, and a
// copy the other cluster cannot find or serve are not restored, and keep the
// entry; manifests and encrypted chunks are not read.
func TestFsVerifyRestoreFromFilerCopyKeepsEntryItCannotRead(t *testing.T) {
	ft := newFilerCopyTest(t)
	ft.proxy.update(func() { ft.proxy.down[15] = true })
	manifest := testChunk(14, 5, 0x55, 0, len(ft.data), "")
	manifest.IsChunkManifest = true
	encrypted := testChunk(14, 6, 0x66, 0, len(ft.data), etagOf(ft.data))
	encrypted.CipherKey = []byte("0123456789abcdef0123456789abcdef")
	// a manifest of the copied entry the other cluster does not hold
	copyManifest := testChunk(17, 1, 0x77, 0, len(ft.data), "")
	copyManifest.IsChunkManifest = true
	for _, c := range []struct {
		name   string
		chunk  *filer_pb.FileChunk
		copied *filer_pb.FileChunk
		reason string
		read   bool
	}{
		{"missing chunk manifest", manifest, syncedCopy(manifest, 7, 101, 0x71), "chunk manifest", false},
		{"encrypted chunk", encrypted, syncedCopy(encrypted, 7, 101, 0x71), "encrypted chunk", false},
		{"manifest of the copy unreadable", ft.lost, copyManifest, "resolve the manifests of the copy", false},
		{"copy the other cluster does not find", ft.lost, syncedCopy(ft.lost, 8, 101, 0x71), ": copy " + needle.NewFileId(8, 101, 0x71).String() + ": 404 Not Found", true},
		{"copy on a volume server that is down", ft.lost, syncedCopy(ft.lost, 15, 101, 0x71), ": copy " + needle.NewFileId(15, 101, 0x71).String() + ": 500 Internal Server Error", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			chunks := []*filer_pb.FileChunk{c.chunk}
			filer, other := ft.filers(chunks, []*filer_pb.FileChunk{c.copied})
			cmd, output, uploads := newFilerRestoreTestCommand(t, filer, other)
			_, needleReads := ft.proxy.counts()

			ft.repair(t, cmd, filer, chunks)
			if len(*uploads) != 0 || len(filer.updates) != 0 {
				t.Fatalf("uploads=%d updates=%d, want the entry kept as it is\n%s", len(*uploads), len(filer.updates), output)
			}
			if !strings.Contains(output.String(), string(ft.path)+" chunk "+c.chunk.GetFileIdString()+": ") || !strings.Contains(output.String(), c.reason) {
				t.Errorf("output lacks the reason %q:\n%s", c.reason, output)
			}
			// a needle read names the copy's file id, not the proxy URL
			if c.read && strings.Contains(output.String(), util_http.ProxyChunkIdParam) {
				t.Errorf("output names the proxy URL:\n%s", output)
			}
			if _, after := ft.proxy.counts(); (after > needleReads) != c.read {
				t.Errorf("needle read=%v, want %v", after > needleReads, c.read)
			}
		})
	}
}

// A gzipped needle is restored in its stored form, and an uncompressed one as
// it is, also for a chunk filer.sync carried the compressed flag over to.
func TestFsVerifyRestoreFromFilerCopyKeepsTheStoredForm(t *testing.T) {
	ft := newFilerCopyTest(t)
	for _, c := range []struct {
		name    string
		key     uint64
		cookie  uint32
		stored  []byte
		gzipped bool
	}{
		{"gzipped needle", 104, 0x74, ft.gzipped, true},
		{"uncompressed needle", 101, 0x71, ft.data, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			lost := testChunk(14, 4, 0x44, 0, len(ft.data), etagOf(ft.data))
			lost.IsCompressed = true
			chunks := []*filer_pb.FileChunk{lost}
			filer, other := ft.filers(chunks, []*filer_pb.FileChunk{syncedCopy(lost, 7, c.key, c.cookie)})
			cmd, output, uploads := newFilerRestoreTestCommand(t, filer, other)

			restored, _ := cmd.restoreEntry(ft.path, ft.attr, chunks, chunks)
			if !restored || len(*uploads) != 1 || (*uploads)[0].gzipped != c.gzipped || !bytes.Equal((*uploads)[0].data, c.stored) {
				t.Fatalf("restored=%v uploads=%+v, want the stored bytes restored with gzipped=%v\n%s", restored, *uploads, c.gzipped, output)
			}
		})
	}
}

// The copy of a chunk is found inside the manifests of the copied entry,
// read through the chunk proxy.
func TestFsVerifyRestoreFromFilerCopyInsideManifest(t *testing.T) {
	ft := newFilerCopyTest(t)
	copyManifest := testChunk(8, 1, 0x88, 0, len(ft.data), "")
	copyManifest.IsChunkManifest = true
	blob, err := proto.Marshal(&filer_pb.FileChunkManifest{Chunks: []*filer_pb.FileChunk{syncedCopy(ft.lost, 7, 101, 0x71)}})
	if err != nil {
		t.Fatal(err)
	}
	ft.proxy.update(func() { ft.proxy.needles[[2]uint64{8, 1}] = copyTestNeedle{cookie: 0x88, data: blob} })
	chunks := []*filer_pb.FileChunk{ft.lost}
	filer, other := ft.filers(chunks, []*filer_pb.FileChunk{copyManifest})
	cmd, output, uploads := newFilerRestoreTestCommand(t, filer, other)

	restored, _ := cmd.restoreEntry(ft.path, ft.attr, chunks, chunks)
	if !restored || len(*uploads) != 1 || !bytes.Equal((*uploads)[0].data, ft.data) {
		t.Fatalf("restored=%v uploads=%d, want the copy's bytes restored\n%s", restored, len(*uploads), output)
	}
}

// The entry read last answers for the chunks it holds copies of. Each pass
// of a restore, finding the copies, then reading them, reads the entry at
// most once more, for a chunk it holds no copy of: a copy filer.sync made
// since is found, also when the same path is repaired again, but an entry
// without copies is not read once per chunk.
func TestFsVerifyRestoreFromFilerCopyReadsEntryOncePerPass(t *testing.T) {
	ft := newFilerCopyTest(t)
	lacking := []*filer_pb.FileChunk{
		testChunk(14, 2, 0x22, int64(len(ft.data)), len(ft.data), etagOf(ft.data)),
		testChunk(14, 3, 0x33, 2*int64(len(ft.data)), len(ft.data), etagOf(ft.data)),
	}
	for _, c := range []struct {
		name     string
		copies   []*filer_pb.FileChunk
		restored uint64
	}{
		{"no entry at the path", nil, 0},
		{"entry without copies", []*filer_pb.FileChunk{testChunk(7, 102, 0x72, 0, len(ft.data), "")}, 0},
		{"one copy beside chunks without", []*filer_pb.FileChunk{syncedCopy(ft.lost, 7, 101, 0x71)}, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			chunks := append([]*filer_pb.FileChunk{ft.lost}, lacking...)
			filer, other := ft.filers(chunks, c.copies)
			cmd, output, uploads := newFilerRestoreTestCommand(t, filer, other)
			before := other.lookups.Load()

			ft.repair(t, cmd, filer, chunks)
			if lookups := other.lookups.Load() - before; lookups != 1 || len(*uploads) != int(c.restored) {
				t.Fatalf("%d lookups, %d uploads, want 1 lookup and %d restored\n%s", lookups, len(*uploads), c.restored, output)
			}
		})
	}

	t.Run("copy made since", func(t *testing.T) {
		filer, other := ft.filers([]*filer_pb.FileChunk{ft.lost, lacking[0]}, []*filer_pb.FileChunk{syncedCopy(ft.lost, 7, 101, 0x71)})
		cmd, _, _ := newFilerRestoreTestCommand(t, filer, other)
		source := cmd.restore.(*filerCopySource)
		source.startPass()
		if _, err := source.findCopy(ft.path, ft.lost); err != nil {
			t.Fatal(err)
		}
		copied := other.entries[string(ft.path)]
		copied.Chunks = append(copied.Chunks, syncedCopy(lacking[0], 7, 101, 0x71))
		if _, err := source.findCopy(ft.path, lacking[0]); !restoreSourceMayHold(err) {
			t.Fatalf("in the pass that read the entry: got %v, want a may-hold error", err)
		}
		source.startPass()
		if _, _, err := source.readCopy(ft.path, lacking[0]); err != nil {
			t.Fatalf("in the next pass: %v", err)
		}
		// the copy is found by the entry's path, never by a file id alone
		if _, err := source.readNeedle(7, 101, 0x71); !restoreSourceMayHold(err) {
			t.Errorf("readNeedle: got %v, want a may-hold error", err)
		}
	})

	t.Run("copy moved since", func(t *testing.T) {
		filer, other := ft.filers([]*filer_pb.FileChunk{ft.lost}, []*filer_pb.FileChunk{syncedCopy(ft.lost, 8, 101, 0x71)})
		cmd, _, _ := newFilerRestoreTestCommand(t, filer, other)
		source := cmd.restore.(*filerCopySource)
		source.startPass()
		if _, err := source.findCopy(ft.path, ft.lost); err != nil {
			t.Fatal(err)
		}
		other.entries[string(ft.path)].Chunks = []*filer_pb.FileChunk{syncedCopy(ft.lost, 7, 101, 0x71)}
		source.startPass()
		n, copied, err := source.readCopy(ft.path, ft.lost)
		if err != nil || !bytes.Equal(n.Data, ft.data) || copied.chunk.GetFileIdString() != needle.NewFileId(7, 101, 0x71).String() {
			t.Fatalf("readCopy: %v, want the copy the entry names now", err)
		}
	})

	// -metadataFromLog can repair one path several times in a row
	t.Run("same path repaired again", func(t *testing.T) {
		chunks := []*filer_pb.FileChunk{ft.lost}
		filer, other := ft.filers(chunks, []*filer_pb.FileChunk{testChunk(7, 102, 0x72, 0, len(ft.data), "")})
		cmd, output, uploads := newFilerRestoreTestCommand(t, filer, other)
		if restored, _ := cmd.restoreEntry(ft.path, ft.attr, chunks, chunks); restored {
			t.Fatalf("restored without a copy\n%s", output)
		}
		copied := other.entries[string(ft.path)]
		copied.Chunks = append(copied.Chunks, syncedCopy(ft.lost, 7, 101, 0x71))
		if restored, _ := cmd.restoreEntry(ft.path, ft.attr, chunks, chunks); !restored || len(*uploads) != 1 {
			t.Fatalf("restored=%v uploads=%d, want the copy made since restored\n%s", restored, len(*uploads), output)
		}
	})
}

// A chunk restored from a copy names the copy as its source, as filer.sync
// names the chunk it copies from, at the top of the entry and inside a
// manifest: the copy still names the first lost file id, so a second loss
// is restored from the same copy. A chunk that names a source in a third
// cluster keeps it.
func TestFsVerifyRestoreFromFilerCopyBecomesTheSource(t *testing.T) {
	ft := newFilerCopyTest(t)
	copied := syncedCopy(ft.lost, 7, 101, 0x71)

	t.Run("second loss", func(t *testing.T) {
		filer, other := ft.filers([]*filer_pb.FileChunk{ft.lost}, []*filer_pb.FileChunk{copied})
		cmd, output, uploads := newFilerRestoreTestCommand(t, filer, other)
		for loss := 1; loss <= 2; loss++ {
			chunks := filer.entries[string(ft.path)].Chunks
			if restored, _ := cmd.restoreEntry(ft.path, ft.attr, chunks, chunks); !restored {
				t.Fatalf("loss %d not restored\n%s", loss, output)
			}
			got := filer.entries[string(ft.path)].Chunks[0]
			if !proto.Equal(got.Fid, &filer_pb.FileId{VolumeId: 9, FileKey: uint64(100 + loss), Cookie: 0xabcd}) || !proto.Equal(sourceFidOf(got), copied.Fid) || !bytes.Equal((*uploads)[loss-1].data, ft.data) {
				t.Fatalf("loss %d: chunk %v, want the copy's bytes under a new file id, naming the copy\n%s", loss, got, output)
			}
		}
	})

	t.Run("inside a manifest", func(t *testing.T) {
		held := []*filer_pb.FileChunk{ft.lost, testChunk(14, 2, 0x22, int64(len(ft.data)), 10, "")}
		manifest := testChunk(18, 1, 0x88, 0, len(ft.data)+10, "")
		manifest.IsChunkManifest = true
		filer, other := ft.filers([]*filer_pb.FileChunk{manifest}, []*filer_pb.FileChunk{copied})
		filer.volumeUrls = map[string]string{"18": startStubManifestVolume(t, map[*filer_pb.FileChunk][]*filer_pb.FileChunk{manifest: held})}
		cmd, output, uploads := newFilerRestoreTestCommand(t, filer, other)

		if restored, _ := cmd.restoreEntry(ft.path, ft.attr, []*filer_pb.FileChunk{manifest}, held[:1]); !restored || len(*uploads) != 2 {
			t.Fatalf("restored=%v uploads=%d, want the chunk and its manifest\n%s", restored, len(*uploads), output)
		}
		m := &filer_pb.FileChunkManifest{}
		if err := proto.Unmarshal((*uploads)[1].data, m); err != nil {
			t.Fatal(err)
		}
		if len(m.Chunks) != 2 || !proto.Equal(sourceFidOf(m.Chunks[0]), copied.Fid) || sourceFidOf(m.Chunks[1]) != nil {
			t.Fatalf("rewritten manifest holds %v, want the restored chunk naming the copy", m.Chunks)
		}
	})

	t.Run("source in a third cluster", func(t *testing.T) {
		lost := proto.Clone(ft.lost).(*filer_pb.FileChunk)
		lost.SourceFid = &filer_pb.FileId{VolumeId: 30, FileKey: 1, Cookie: 0x31}
		filer, other := ft.filers([]*filer_pb.FileChunk{lost}, []*filer_pb.FileChunk{syncedCopy(lost, 7, 101, 0x71)})
		cmd, output, _ := newFilerRestoreTestCommand(t, filer, other)

		chunks := []*filer_pb.FileChunk{lost}
		if restored, _ := cmd.restoreEntry(ft.path, ft.attr, chunks, chunks); !restored {
			t.Fatalf("not restored\n%s", output)
		}
		if got := filer.entries[string(ft.path)].Chunks[0]; !proto.Equal(sourceFidOf(got), lost.SourceFid) {
			t.Errorf("source file id %v, want the third cluster's %v", sourceFidOf(got), lost.SourceFid)
		}
	})
}

// A needle longer than the chunk, which a truncate leaves, is restored only
// when an MD5-sized ETag names it, as filer.sync copies it; without one it
// may as well hold other content, and the entry is kept.
func TestFsVerifyRestoreFromFilerCopyLongerThanTheChunk(t *testing.T) {
	ft := newFilerCopyTest(t)
	for _, c := range []struct {
		name   string
		size   int
		etag   string
		reason string
	}{
		{"chunk's size, no etag", len(ft.data), "", ""},
		{"longer, etag names it", len(ft.data) - 5, etagOf(ft.data), ""},
		{"longer, no etag", len(ft.data) - 5, "", "no etag tells a truncate from other content"},
		{"longer, needle CRC as etag", len(ft.data) - 5, "3c5ee6f1", "no etag tells a truncate from other content"},
	} {
		t.Run(c.name, func(t *testing.T) {
			lost := testChunk(14, 1, 0x11, 0, c.size, c.etag)
			filer, other := ft.filers([]*filer_pb.FileChunk{lost}, []*filer_pb.FileChunk{syncedCopy(lost, 7, 101, 0x71)})
			cmd, _, _ := newFilerRestoreTestCommand(t, filer, other)

			n, _, err := cmd.restore.(*filerCopySource).readCopy(ft.path, lost)
			if c.reason == "" && (err != nil || !bytes.Equal(n.Data, ft.data)) {
				t.Fatalf("got %v, want the whole needle", err)
			}
			if c.reason != "" && (!restoreSourceMayHold(err) || !strings.Contains(err.Error(), c.reason)) {
				t.Fatalf("got %v, want a may-hold error %q", err, c.reason)
			}
		})
	}
}

// A failed read is tried once more: the filer picks one of the volume's
// locations per request.
func TestFsVerifyRestoreFromFilerCopyTriesAFailedReadAgain(t *testing.T) {
	ft := newFilerCopyTest(t)
	filer, other := ft.filers([]*filer_pb.FileChunk{ft.lost}, []*filer_pb.FileChunk{syncedCopy(ft.lost, 7, 101, 0x71)})
	cmd, _, _ := newFilerRestoreTestCommand(t, filer, other)
	source := cmd.restore.(*filerCopySource)

	ft.proxy.update(func() { ft.proxy.failures = 1 })
	n, _, err := source.readCopy(ft.path, ft.lost)
	if err != nil || !bytes.Equal(n.Data, ft.data) {
		t.Fatalf("after one failed read: %v", err)
	}
	if _, needleReads := ft.proxy.counts(); needleReads != 2 {
		t.Errorf("%d reads, want 2", needleReads)
	}
}

// A source that is the filer being verified, or lacks the verified path, is
// refused before anything is read or changed.
func TestFsVerifyRestoreFromFilerRefusesWrongFiler(t *testing.T) {
	ft := newFilerCopyTest(t)
	chunks := []*filer_pb.FileChunk{ft.lost}
	filer, other := ft.filers(chunks, []*filer_pb.FileChunk{syncedCopy(ft.lost, 7, 101, 0x71)})
	cmd, _, _ := newRepairTestCommand(t, filer)
	otherFiler := startCopyTestFiler(t, other)
	for _, c := range []struct {
		name    string
		filer   pb.ServerAddress
		path    string
		copyDir string
		reason  string
	}{
		{"the filer being verified", cmd.env.option.FilerAddress, "/buckets/backup-bucket", "", "has the signature of the filer being verified"},
		{"without the verified path", otherFiler, "/buckets/other-bucket", "", "has no /buckets/other-bucket"},
		{"with the verified path", otherFiler, "/buckets/backup-bucket", "", ""},
		{"with the verified path and a trailing slash", otherFiler, "/buckets/backup-bucket/", "", ""},
		{"for the root", otherFiler, "/", "", ""},
		{"with the directory of the copy", otherFiler, "/buckets/other-bucket", "/buckets/backup-bucket/", ""},
		{"without the directory of the copy", otherFiler, "/buckets/backup-bucket", "/backup/backup-bucket", "has no /backup/backup-bucket"},
		{"with a relative directory of the copy", otherFiler, "/buckets/backup-bucket", "buckets/backup-bucket", "is not an absolute path"},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, err := openFilerCopySource(cmd.env, c.filer, c.path, c.copyDir)
			if c.reason == "" && err != nil || c.reason != "" && (err == nil || !strings.Contains(err.Error(), c.reason)) {
				t.Fatalf("err=%v, want %q", err, c.reason)
			}
		})
	}

	err := cmd.Do([]string{"-restoreFromFiler", string(cmd.env.option.FilerAddress), "/buckets/backup-bucket"}, cmd.env, &bytes.Buffer{})
	if err == nil || !strings.Contains(err.Error(), "has the signature of the filer being verified") || len(filer.deleted) != 0 || len(filer.updates) != 0 {
		t.Fatalf("err=%v deleted=%v updates=%d, want the run refused before any change", err, filer.deleted, len(filer.updates))
	}
}

func TestFsVerifyRestoreFromFilerFlags(t *testing.T) {
	commandEnv, _, cleanup := newFsVerifyTestCommandEnv(t, &fsVerifyTestFilerServer{}, &fsVerifyTestVolumeServer{})
	defer cleanup()
	filerAddress := string(commandEnv.option.FilerAddress)
	for _, c := range []struct {
		name string
		args []string
		err  string
	}{
		{"with -restoreFrom", []string{"-restoreFrom", t.TempDir(), "-restoreFromFiler", filerAddress, "/"}, "-restoreFrom cannot be combined with -restoreFromFiler"},
		{"with -rehomeShadowed", []string{"-rehomeShadowed", "-restoreFromFiler", filerAddress, "/"}, "-rehomeShadowed cannot be combined"},
		{"-restoreFromFilerPath alone", []string{"-restoreFromFilerPath", "/backup", "/"}, "-restoreFromFilerPath needs -restoreFromFiler"},
		// filer.sync would replicate the delete to the copy
		{"with -pruneEntries", []string{"-pruneEntries", "-restoreFromFiler", filerAddress, "/"}, "-restoreFromFiler cannot be combined with -pruneEntries"},
		// the filer does not answer its configuration
		{"filer not answering", []string{"-restoreFromFiler", filerAddress, "/"}, "open restore source: filer "},
	} {
		t.Run(c.name, func(t *testing.T) {
			err := (&commandFsVerify{}).Do(c.args, commandEnv, &bytes.Buffer{})
			if err == nil || !strings.Contains(err.Error(), c.err) {
				t.Fatalf("err=%v, want %q", err, c.err)
			}
		})
	}
}
