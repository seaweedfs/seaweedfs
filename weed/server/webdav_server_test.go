package weed_server

import (
	"context"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"time"

	"golang.org/x/net/webdav"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/buffered_writer"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"github.com/stretchr/testify/assert"
)

func TestToFileInfoName(t *testing.T) {
	tests := []struct {
		fullpath string
		want     string
	}{
		{"/photo.jpg", "photo.jpg"},
		{"/Images/photo.jpg", "photo.jpg"},
		{"/Images/2026/photo.jpg", "photo.jpg"},
		{"/Images", "Images"},
		{"/Images/", "Images"},
		{"/", ""},
	}
	for _, tt := range tests {
		entry := &filer_pb.Entry{Name: "photo.jpg", Attributes: &filer_pb.FuseAttributes{}}
		fi := toFileInfo(util.FullPath(tt.fullpath), entry)
		if fi.Name() != tt.want {
			t.Errorf("toFileInfo(%q).Name() = %q, want %q (DAV:displayname must not carry the path)", tt.fullpath, fi.Name(), tt.want)
		}
	}
}

func TestToFileInfoRootIsDirectory(t *testing.T) {
	entry := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{}}
	if !toFileInfo("/", entry).IsDir() {
		t.Error("root is not a directory")
	}
}

func TestToFileInfoETag(t *testing.T) {
	file := func(etags ...string) *filer_pb.Entry {
		entry := &filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{}}
		for i, etag := range etags {
			entry.Chunks = append(entry.Chunks, &filer_pb.FileChunk{FileId: fmt.Sprintf("1,%x", i+1), ETag: etag})
		}
		return entry
	}

	digestless := toFileInfo("/f", file("", "")).etag
	if digestless == "" || digestless == filer.ETagChunks(file("", "").Chunks) {
		t.Errorf("chunks without digests got etag %q; every 2-chunk file would share it", digestless)
	}
	moved := file("", "")
	moved.Chunks[1].FileId = "2,03"
	if etag := toFileInfo("/f", moved).etag; etag == digestless {
		t.Errorf("chunks without digests in other needles got the same etag %q", etag)
	}
	if etag := toFileInfo("/f", file("XUFAKrxLKna5cZ2REBfFkg==", "XUFAKrxLKna5cZ2REBfFkg==")).etag; etag == "" {
		t.Error("chunks with digests got no etag")
	}
	inline := func(content string) string {
		entry := file()
		entry.Content = []byte(content)
		entry.Attributes.Mtime = 1700000000
		return toFileInfo("/f", entry).etag
	}
	if hello, world := inline("hello"), inline("world"); hello == "" || hello == world {
		t.Errorf("inline contents of one size and mtime got etags %q and %q; a replace would answer 304", hello, world)
	}
	// what inline content reads as changes with the file's size
	sized := func(size uint64) string {
		entry := file()
		entry.Content = []byte("hello")
		entry.Attributes.FileSize = size
		return toFileInfo("/f", entry).etag
	}
	if whole, grown := sized(5), sized(9); whole == grown {
		t.Errorf("inline content grown by a size change kept etag %q", whole)
	}
	stored := file()
	stored.Content, stored.Attributes.FileSize, stored.Attributes.Md5 = []byte("hello world"), 5, util.Md5([]byte("hello world"))
	if etag := toFileInfo("/f", stored).etag; etag == util.Md5String(stored.Content) {
		t.Errorf("inline content cut by a size change kept the stored md5 %q", etag)
	}
	// whole inline content never gets a resized file's tag, whatever it spells
	for _, content := range []string{"resized;9;hello", "9;hello"} {
		whole := file()
		whole.Content, whole.Attributes.FileSize = []byte(content), uint64(len(content))
		if etag := toFileInfo("/f", whole).etag; etag == sized(9) {
			t.Errorf("inline content %q got the etag of hello resized to 9: %q", content, etag)
		}
	}
	withMd5 := file("")
	withMd5.Attributes.Md5 = []byte{0xab}
	if etag := toFileInfo("/f", withMd5).etag; etag != "ab" {
		t.Errorf("entry md5 etag = %q, want ab", etag)
	}
}

func TestPutAnswersCommittedETag(t *testing.T) {
	outcome := &putOutcome{}
	f := &WebDavFile{
		bufWriter: buffered_writer.NewBufferedWriteCloser(1024),
		entry:     &filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{}},
		ctx:       context.WithValue(context.Background(), putOutcomeKey{}, outcome),
	}
	// the last chunk is only uploaded by Close
	f.bufWriter.FlushFunc = func(data []byte, offset int64) error {
		f.entry.Chunks = append(f.entry.Chunks, &filer_pb.FileChunk{FileId: "1,01", ETag: "XUFAKrxLKna5cZ2REBfFkg=="})
		return nil
	}
	if _, err := f.bufWriter.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	rec := httptest.NewRecorder()
	// webdav.Handler sets the ETag from a Stat made before Close committed
	rec.Header().Set("ETag", `"d41d8cd98f00b204e9800998ecf8427e-0"`)
	(&putOutcomeWriter{ResponseWriter: rec, outcome: outcome}).WriteHeader(http.StatusCreated)
	if got, want := rec.Header().Get("ETag"), `"5d41402abc4b2a76b9719d911017c592"`; got != want {
		t.Errorf("PUT ETag = %s, want the committed %s", got, want)
	}
}

func TestFileInfoETag(t *testing.T) {
	ctx := context.Background()

	if _, err := (&FileInfo{}).ETag(ctx); err != webdav.ErrNotImplemented {
		t.Errorf("empty etag returned %v, want ErrNotImplemented so webdav derives one", err)
	}
	etag, err := (&FileInfo{etag: "abc"}).ETag(ctx)
	if err != nil || etag != `"abc"` {
		t.Fatalf("ETag() = %q, %v, want %q, nil", etag, err, `"abc"`)
	}

	// webdav hands the tag to http.ServeContent, which only matches quoted tags.
	req := httptest.NewRequest(http.MethodGet, "/f", nil)
	req.Header.Set("If-None-Match", etag)
	rec := httptest.NewRecorder()
	rec.Header().Set("ETag", etag)
	http.ServeContent(rec, req, "f", time.Time{}, strings.NewReader("hello"))
	if rec.Code != http.StatusNotModified {
		t.Errorf("If-None-Match with the served ETag got %d, want 304", rec.Code)
	}
}

type noVolumeFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
}

func (f *noVolumeFiler) LookupVolume(_ context.Context, _ *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	return &filer_pb.LookupVolumeResponse{LocationsMap: map[string]*filer_pb.Locations{}}, nil
}

type createRecordingFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	req    *filer_pb.CreateEntryRequest
	delReq *filer_pb.DeleteEntryRequest
	dirs   map[string]bool // folders that exist, by full path
	files  map[string]bool // files that exist, by full path
}

func (f *createRecordingFiler) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	p := string(util.NewFullPath(req.Directory, req.Name))
	if f.dirs[p] {
		return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{
			Name:        req.Name,
			IsDirectory: true,
			Attributes:  &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755)},
		}}, nil
	}
	if f.files[p] {
		return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{
			Name:       req.Name,
			Attributes: &filer_pb.FuseAttributes{FileMode: 0644},
		}}, nil
	}
	return nil, filer_pb.ErrNotFound
}

func (f *createRecordingFiler) CreateEntry(_ context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	f.req = req
	p := string(util.NewFullPath(req.Directory, req.Entry.Name))
	resp := &filer_pb.CreateEntryResponse{}
	if f.dirs[p] && !req.Entry.IsDirectory {
		resp.Error = "existing entry is a directory"
		resp.ErrorCode = filer_pb.FilerError_EXISTING_IS_DIRECTORY
		return resp, nil
	}
	if req.OExcl && (f.files[p] || f.dirs[p]) {
		resp.Error = "entry already exists"
		resp.ErrorCode = filer_pb.FilerError_ENTRY_ALREADY_EXISTS
		return resp, nil
	}
	if f.files[p] {
		resp.MetadataEvent = &filer_pb.SubscribeMetadataResponse{
			EventNotification: &filer_pb.EventNotification{
				OldEntry: &filer_pb.Entry{Name: req.Entry.Name},
			},
		}
	}
	if f.files == nil {
		f.files = map[string]bool{}
	}
	f.files[p] = true
	return resp, nil
}

func (f *createRecordingFiler) DeleteEntry(_ context.Context, req *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	f.delReq = req
	return &filer_pb.DeleteEntryResponse{}, nil
}

type deleteRecordingFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	req      *filer_pb.DeleteEntryRequest
	existing *filer_pb.Entry
}

func (f *deleteRecordingFiler) LookupDirectoryEntry(_ context.Context, _ *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if f.existing == nil {
		return nil, filer_pb.ErrNotFound
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: f.existing}, nil
}

func (f *deleteRecordingFiler) DeleteEntry(_ context.Context, req *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	f.req = req
	return &filer_pb.DeleteEntryResponse{}, nil
}

func (f *deleteRecordingFiler) CreateEntry(_ context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	if f.existing != nil && f.existing.IsDirectory && !req.Entry.IsDirectory {
		return &filer_pb.CreateEntryResponse{
			Error:     "existing entry is a directory",
			ErrorCode: filer_pb.FilerError_EXISTING_IS_DIRECTORY,
		}, nil
	}
	return &filer_pb.CreateEntryResponse{}, nil
}

func startFakeWebDavFiler(t *testing.T, impl filer_pb.SeaweedFilerServer) pb.ServerAddress {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(srv, impl)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	address := pb.ServerAddress(fmt.Sprintf("127.0.0.1:1.%d", lis.Addr().(*net.TCPAddr).Port))
	// The gRPC connection cache is process-wide: a failed channel another test
	// left for this port would fail the first RPC with a stale "connection refused".
	pb.InvalidateGrpcConnection(address.ToGrpcAddress())
	return address
}

// WebDavFile.Read must fail when chunk manifest resolution fails, instead of streaming zeros.
func TestWebDavFile_Read_ManifestResolveFailure(t *testing.T) {
	filerAddr := startFakeWebDavFiler(t, &noVolumeFiler{})
	fc := wdclient.NewFilerClient([]pb.ServerAddress{filerAddr}, grpc.WithTransportCredentials(insecure.NewCredentials()), "")
	t.Cleanup(fc.Close)

	fs := &WebDavFileSystem{filerClient: fc}
	entry := &filer_pb.Entry{
		Name:       "file",
		Attributes: &filer_pb.FuseAttributes{FileSize: 1 << 20},
		Chunks: []*filer_pb.FileChunk{
			{FileId: "1,1679011dc64abd40", IsChunkManifest: true, Offset: 0, Size: 1 << 20},
		},
	}
	f := &WebDavFile{fs: fs, name: "/file", entry: entry, ctx: context.Background()}

	n, err := f.Read(make([]byte, 16))
	assert.Error(t, err)
	assert.Equal(t, 0, n)
}

// Small files stored inline in the entry have no chunks to read from.
func TestWebDavFile_Read_InlineContent(t *testing.T) {
	content := []byte("hello inline")
	entry := &filer_pb.Entry{
		Name:       "small.txt",
		Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(content))},
		Content:    content,
	}
	filerAddr := startFakeWebDavFiler(t, &noVolumeFiler{})
	fc := wdclient.NewFilerClient([]pb.ServerAddress{filerAddr}, grpc.WithTransportCredentials(insecure.NewCredentials()), "")
	t.Cleanup(fc.Close)
	f := &WebDavFile{fs: &WebDavFileSystem{filerClient: fc}, name: "/small.txt", entry: entry, ctx: context.Background()}

	got, err := io.ReadAll(f)
	assert.NoError(t, err)
	assert.Equal(t, content, got)

	_, err = f.Seek(6, io.SeekStart)
	assert.NoError(t, err)
	buf := make([]byte, 3)
	n, err := f.Read(buf)
	assert.NoError(t, err)
	assert.Equal(t, "inl", string(buf[:n]))
}

// A file's size can differ from its inline content: an SFTP setstat changes
// only the size. The file is its size, with the content as its first bytes
// and zeros after.
func TestWebDavGetInlineContentReadsFileSize(t *testing.T) {
	tests := []struct {
		name    string
		content string
		size    uint64
		want    string
	}{
		{"content shorter than the size", "hello", 9, "hello\x00\x00\x00\x00"},
		{"content longer than the size", "hello world", 5, "hello"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			entry := &filer_pb.Entry{Name: "f", Content: []byte(tt.content), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: tt.size}}
			fake, _ := newWebDavLockFS(t, map[string]*filer_pb.Entry{"/buckets/b/f": entry})
			davFs, err := NewWebDavFileSystem(&WebDavOption{Filer: fake.option.Filer, GrpcDialOption: fake.option.GrpcDialOption, CacheDir: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(davFs.(*WebDavFileSystem).filerClient.Close)
			h := davHandler(davFs)

			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/buckets/b/f", nil))
			assert.Equal(t, http.StatusOK, rec.Code)
			assert.Equal(t, fmt.Sprint(len(tt.want)), rec.Header().Get("Content-Length"))
			assert.Equal(t, tt.want, rec.Body.String())
			// a client that cached the content as it was before the size
			// changed must not get a 304
			assert.NotEqual(t, `"`+util.Md5String([]byte(tt.content))+`"`, rec.Header().Get("ETag"))

			// every range, so reads start inside the content and after it
			for start := 0; start < len(tt.want); start++ {
				req := httptest.NewRequest(http.MethodGet, "/buckets/b/f", nil)
				req.Header.Set("Range", fmt.Sprintf("bytes=%d-", start))
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req)
				assert.Equal(t, http.StatusPartialContent, rec.Code, "range from %d", start)
				assert.Equal(t, tt.want[start:], rec.Body.String(), "range from %d", start)
			}

			// one byte at a time through the file, then EOF at the size
			f, err := davFs.OpenFile(context.Background(), "/buckets/b/f", os.O_RDONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			got, err := io.ReadAll(iotest.OneByteReader(f))
			assert.NoError(t, err)
			assert.Equal(t, tt.want, string(got))

			// a seek before the start is refused and leaves the position
			pos, err := f.Seek(-1, io.SeekStart)
			assert.Error(t, err)
			assert.Equal(t, int64(len(tt.want)), pos)
			// as are a seek past the largest offset and an unknown whence
			_, err = f.Seek(math.MaxInt64, io.SeekCurrent)
			assert.Error(t, err)
			_, err = f.Seek(0, 7)
			assert.Error(t, err)
		})
	}
}

// Content next to chunks may be a rewrite that left the old chunks behind
// (filer.SaveInsideFiler), so it is read alone, without fetching the chunks.
func TestWebDavFile_Read_InlineContentNextToChunks(t *testing.T) {
	entry := &filer_pb.Entry{
		Name:       "f",
		Attributes: &filer_pb.FuseAttributes{FileSize: 3},
		Content:    []byte("new"),
		Chunks:     []*filer_pb.FileChunk{{FileId: "1,1679011dc64abd40", Offset: 0, Size: 1 << 20}},
	}
	filerAddr := startFakeWebDavFiler(t, &noVolumeFiler{})
	fc := wdclient.NewFilerClient([]pb.ServerAddress{filerAddr}, grpc.WithTransportCredentials(insecure.NewCredentials()), "")
	t.Cleanup(fc.Close)
	f := &WebDavFile{fs: &WebDavFileSystem{filerClient: fc}, name: "/f", entry: entry, ctx: context.Background()}

	got, err := io.ReadAll(f)
	assert.NoError(t, err)
	assert.Equal(t, "new", string(got))
}

// MKCOL paths end in "/"; the entry must be created under its own name, not as "" inside itself.
func TestWebDavFileSystem_Mkdir_EntryName(t *testing.T) {
	filer := &createRecordingFiler{dirs: map[string]bool{"/dir": true}}
	filerAddr := startFakeWebDavFiler(t, filer)
	fs := &WebDavFileSystem{option: &WebDavOption{
		Filer:          filerAddr,
		GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
	}}

	assert.NoError(t, fs.Mkdir(context.Background(), "/dir/sub/", 0755))
	if assert.NotNil(t, filer.req) {
		assert.Equal(t, "/dir", filer.req.Directory)
		assert.Equal(t, "sub", filer.req.Entry.Name)
		assert.True(t, filer.req.Entry.IsDirectory)
	}
}

// MKCOL and PUT under a missing folder must fail with 409 (RFC 4918 9.3, 9.7.1),
// which x/net/webdav answers for os.ErrNotExist, and must not create anything.
func TestWebDavFileSystem_MissingParent(t *testing.T) {
	filer := &createRecordingFiler{}
	filerAddr := startFakeWebDavFiler(t, filer)
	fs := &WebDavFileSystem{option: &WebDavOption{
		Filer:          filerAddr,
		GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
	}}

	assert.ErrorIs(t, fs.Mkdir(context.Background(), "/missing/sub/", 0755), os.ErrNotExist)
	_, err := fs.OpenFile(context.Background(), "/missing/f.txt", os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0644)
	assert.ErrorIs(t, err, os.ErrNotExist)
	assert.Nil(t, filer.req)

	assert.NoError(t, fs.Mkdir(context.Background(), "/top/", 0755), "a folder at the root needs no parent")
}

// The folder -filer.path names need not exist: it is an empty collection, and
// the first write into it creates it.
func TestMissingFilerRootPath(t *testing.T) {
	filer := &createRecordingFiler{}
	dav := newTestDavFS(t, filer)
	dav.option.FilerRootPath = "/dav"
	h := davHandler(NewWrappedFs(dav, "/dav"))

	for _, c := range []struct {
		method, target string
		status         int
	}{
		{"PROPFIND", "/", http.StatusMultiStatus},
		{"MKCOL", "/d", http.StatusCreated},
		{"MKCOL", "/missing/d", http.StatusConflict},
		{"PUT", "/f", http.StatusCreated},
	} {
		req := httptest.NewRequest(c.method, c.target, nil)
		req.Header.Set("Depth", "0")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != c.status {
			t.Errorf("%s %s = %d, want %d", c.method, c.target, rec.Code, c.status)
		}
	}
}

// An empty PUT never calls Write, so the entry keeps the time it was created with.
func TestWebDavFileSystem_CreateSetsMtime(t *testing.T) {
	filer := &createRecordingFiler{}
	filerAddr := startFakeWebDavFiler(t, filer)
	fs := &WebDavFileSystem{option: &WebDavOption{
		Filer:          filerAddr,
		GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
	}}

	f, err := fs.OpenFile(context.Background(), "/empty.txt", os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0644)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	assert.NotZero(t, filer.req.Entry.Attributes.Mtime)
}

type stampedEntryFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	storedTsNs          int64
	createTsNs          int64
	created             bool
	deleted             bool
	unconditionalDelete bool
	txns                []*filer_pb.ObjectTransactionRequest
}

func (f *stampedEntryFiler) storedEntry(name string) *filer_pb.Entry {
	return &filer_pb.Entry{
		Name:       name,
		Attributes: &filer_pb.FuseAttributes{FileMode: 0644},
		CommitTsNs: f.storedTsNs,
	}
}

func (f *stampedEntryFiler) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if req.Name == "" {
		return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}}, nil
	}
	if !f.created {
		return nil, filer_pb.ErrNotFound
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: f.storedEntry(req.Name)}, nil
}

func (f *stampedEntryFiler) CreateEntry(_ context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	f.created = true
	ts := f.createTsNs
	if ts == 0 && f.storedTsNs != 0 {
		ts = 100
	}
	return &filer_pb.CreateEntryResponse{MetadataEvent: &filer_pb.SubscribeMetadataResponse{
		EventNotification: &filer_pb.EventNotification{NewEntry: &filer_pb.Entry{
			Name:       req.Entry.Name,
			Attributes: &filer_pb.FuseAttributes{FileMode: 0644},
			CommitTsNs: ts,
		}},
	}}, nil
}

func (f *stampedEntryFiler) DeleteEntry(_ context.Context, _ *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	f.unconditionalDelete = true
	return &filer_pb.DeleteEntryResponse{}, nil
}

func (f *stampedEntryFiler) ObjectTransaction(_ context.Context, req *filer_pb.ObjectTransactionRequest) (*filer_pb.ObjectTransactionResponse, error) {
	f.txns = append(f.txns, req)
	if !f.created {
		return &filer_pb.ObjectTransactionResponse{Error: "precondition failed", ErrorCode: filer_pb.FilerError_PRECONDITION_FAILED}, nil
	}
	clauses := req.GetCondition().GetClauses()
	if len(clauses) != 1 || clauses[0].GetKind() != filer_pb.WriteCondition_IF_ENTRY_EQUAL {
		return &filer_pb.ObjectTransactionResponse{Error: "missing IF_ENTRY_EQUAL"}, nil
	}
	if !proto.Equal(clauses[0].GetExpectedEntry(), f.storedEntry("f.txt")) {
		return &filer_pb.ObjectTransactionResponse{Error: "precondition failed", ErrorCode: filer_pb.FilerError_PRECONDITION_FAILED}, nil
	}
	f.deleted = true
	return &filer_pb.ObjectTransactionResponse{}, nil
}

// A failed upload removes the entry its open created, but not a version
// another writer stored over it before the cleanup transaction runs.
func TestWebDavFile_FailedUploadRemovesOnlyItsOwnEntry(t *testing.T) {
	for _, tc := range []struct {
		name       string
		createTsNs int64
		storedTsNs int64
		wantTxns   int
		wantDelete bool
	}{
		{"own entry", 100, 100, 1, true},
		{"replaced by another writer", 100, 200, 1, false},
		{"no commit stamp", 0, 0, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			filer := &stampedEntryFiler{createTsNs: tc.createTsNs, storedTsNs: tc.storedTsNs}
			fs := &WebDavFileSystem{option: &WebDavOption{
				Filer:          startFakeWebDavFiler(t, filer),
				GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
			}}
			f, err := fs.OpenFile(context.Background(), "/f.txt", os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0644)
			if err != nil {
				t.Fatal(err)
			}
			_, err = f.Write([]byte("data"))
			assert.Error(t, err, "the fake filer assigns no volume")
			assert.False(t, filer.unconditionalDelete, "cleanup must not send an unconditional DeleteEntry")
			if assert.Len(t, filer.txns, tc.wantTxns) && tc.wantTxns == 1 {
				txn := filer.txns[0]
				assert.Equal(t, "/f.txt", txn.GetLockKey())
				assert.Equal(t, s3_constants.ObjectWriteRouteKeyPrefix+"/f.txt", txn.GetRouteKey())
				assert.Len(t, txn.GetCondition().GetClauses(), 1)
				assert.Equal(t, filer_pb.WriteCondition_IF_ENTRY_EQUAL, txn.GetCondition().GetClauses()[0].GetKind())
				if assert.Len(t, txn.GetMutations(), 1) {
					assert.Equal(t, filer_pb.ObjectMutation_DELETE, txn.GetMutations()[0].GetType())
					assert.Equal(t, "/", txn.GetMutations()[0].GetDirectory())
					assert.Equal(t, "f.txt", txn.GetMutations()[0].GetName())
				}
			}
			assert.Equal(t, tc.wantDelete, filer.deleted)
		})
	}
}

// A PUT overwrite checks the parent before deleting the file it replaces:
// a failed check must leave the old file in place.
func TestWebDavFileSystem_OverwriteKeepsTargetOnParentFailure(t *testing.T) {
	filer := &createRecordingFiler{files: map[string]bool{"/missing/f.txt": true}}
	filerAddr := startFakeWebDavFiler(t, filer)
	fs := &WebDavFileSystem{option: &WebDavOption{
		Filer:          filerAddr,
		GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
	}}

	_, err := fs.OpenFile(context.Background(), "/missing/f.txt", os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0644)
	assert.ErrorIs(t, err, os.ErrNotExist)
	assert.Nil(t, filer.delReq)
	assert.Nil(t, filer.req)
}

// An overwrite keeps the mode and owner of the file it replaces.
func TestPutKeepsModeAndOwnerOfReplacedFile(t *testing.T) {
	for _, c := range []struct {
		path     string
		mode     uint32
		uid, gid uint32
	}{
		{path: "/run.sh", mode: 0750, uid: 2000, gid: 2001},
		{path: "/no-mode", mode: 0666, uid: 2000, gid: 2001},
		{path: "/new", mode: 0666, uid: 1000, gid: 1001},
	} {
		filer := newUploadFiler(t)
		filer.existing = map[string]*filer_pb.Entry{
			"/run.sh":  {Name: "run.sh", Attributes: &filer_pb.FuseAttributes{FileMode: 0750, Uid: 2000, Gid: 2001}},
			"/no-mode": {Name: "no-mode", Attributes: &filer_pb.FuseAttributes{Uid: 2000, Gid: 2001}},
		}
		fs := newTestDavFS(t, filer)
		fs.option.MaxMB, fs.option.Uid, fs.option.Gid = 1, 1000, 1001
		rec := httptest.NewRecorder()
		davHandler(fs).ServeHTTP(rec, httptest.NewRequest("PUT", c.path, strings.NewReader("new content")))
		if rec.Code/100 != 2 {
			t.Fatalf("PUT %s = %d", c.path, rec.Code)
		}
		got := filer.req.Entry.Attributes
		if got.FileMode != c.mode || got.Uid != c.uid || got.Gid != c.gid {
			t.Errorf("PUT %s stored %o %d:%d, want %o %d:%d", c.path, got.FileMode, got.Uid, got.Gid, c.mode, c.uid, c.gid)
		}
	}
}

// An overwrite takes the mode and owner the replaced file has when it commits.
func TestPutKeepsModeAndOwnerSetDuringUpload(t *testing.T) {
	for _, c := range []struct {
		name     string
		change   func(map[string]*filer_pb.Entry)
		mode     uint32
		uid, gid uint32
	}{
		{"chmod", func(m map[string]*filer_pb.Entry) {
			m["/run.sh"].Attributes = &filer_pb.FuseAttributes{FileMode: 0640, Uid: 3000, Gid: 3001}
		}, 0640, 3000, 3001},
		{"delete", func(m map[string]*filer_pb.Entry) { delete(m, "/run.sh") }, 0666, 1000, 1001},
	} {
		filer := newUploadFiler(t)
		filer.existing = map[string]*filer_pb.Entry{
			"/run.sh": {Name: "run.sh", Attributes: &filer_pb.FuseAttributes{FileMode: 0750, Uid: 2000, Gid: 2001}},
		}
		fs := newTestDavFS(t, filer)
		fs.option.MaxMB, fs.option.Uid, fs.option.Gid = 1, 1000, 1001
		f, err := fs.OpenFile(context.Background(), "/run.sh", os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0666)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write([]byte("new content")); err != nil {
			t.Fatal(err)
		}
		c.change(filer.existing)
		if err := f.Close(); err != nil {
			t.Fatalf("%s: Close: %v", c.name, err)
		}
		if filer.req == nil {
			t.Fatalf("%s: the upload committed no entry", c.name)
		}
		if got := filer.req.Entry.Attributes; got.FileMode != c.mode || got.Uid != c.uid || got.Gid != c.gid {
			t.Errorf("%s during the upload: stored %o %d:%d, want %o %d:%d", c.name, got.FileMode, got.Uid, got.Gid, c.mode, c.uid, c.gid)
		}
	}
}

// A COPY onto a file stores the source's mode and the gateway's owner, as a
// COPY to a new path does, so a private source does not take the readers of
// the file it replaces.
func TestCopyOntoFileTakesSourceMode(t *testing.T) {
	filer := newUploadFiler(t)
	filer.files = map[string]bool{"/src": true, "/shared": true}
	filer.existing = map[string]*filer_pb.Entry{
		"/src":    {Name: "src", Attributes: &filer_pb.FuseAttributes{FileMode: 0600, Uid: 3000, Gid: 3001}},
		"/shared": {Name: "shared", Attributes: &filer_pb.FuseAttributes{FileMode: 0644, Uid: 2000, Gid: 2001}},
	}
	fs := newTestDavFS(t, filer)
	fs.option.MaxMB, fs.option.Uid, fs.option.Gid = 1, 1000, 1001
	req := httptest.NewRequest("COPY", "/src", nil)
	req.Header.Set("Destination", "http://example.com/shared")
	rec := httptest.NewRecorder()
	davHandler(fs).ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("COPY = %d, want 204", rec.Code)
	}
	if filer.req == nil || filer.req.Entry.Name != "shared" {
		t.Fatalf("COPY stored %v, want shared", filer.req)
	}
	if got := filer.req.Entry.Attributes; got.FileMode != 0600 || got.Uid != 1000 || got.Gid != 1001 {
		t.Errorf("COPY stored %o %d:%d, want 600 1000:1001", got.FileMode, got.Uid, got.Gid)
	}
}

// DELETE, and MOVE or COPY with Overwrite: T, remove a collection through RemoveAll, which must take its contents too.
func TestWebDavFileSystem_RemoveAll_Recursive(t *testing.T) {
	fs, filer := newWebDavLockFS(t, map[string]*filer_pb.Entry{"/dir/sub": {Name: "sub", IsDirectory: true}})

	assert.NoError(t, fs.RemoveAll(context.Background(), "/dir/sub"))
	if assert.Len(t, filer.deletes, 1) {
		assert.Equal(t, "/dir", filer.deletes[0].Directory)
		assert.Equal(t, "sub", filer.deletes[0].Name)
		assert.True(t, filer.deletes[0].IsRecursive)
	}

	filer.deletes = nil
	assert.NoError(t, fs.RemoveAll(context.Background(), "/dir/sub/"))
	if assert.Len(t, filer.deletes, 1) {
		assert.Equal(t, "/dir", filer.deletes[0].Directory)
		assert.Equal(t, "sub", filer.deletes[0].Name)
	}

	filer.deletes = nil
	wrapped := NewWrappedFs(fs, "/served")
	assert.Equal(t, os.ErrInvalid, fs.RemoveAll(context.Background(), "/"))
	assert.Equal(t, os.ErrInvalid, wrapped.RemoveAll(context.Background(), "/../"))
	assert.Equal(t, os.ErrInvalid, wrapped.Rename(context.Background(), "/", "/x"))
	assert.Empty(t, filer.deletes)
}

// MOVE or COPY into an ancestor destination is refused before the
// destination is removed: removing it first would delete the source too.
func TestCopyMoveGuardHandler(t *testing.T) {
	called := false
	h := copyMoveGuardHandler{
		fs: &stubDavFs{
			present: map[string]bool{"/dir": true, "/dir/sub": true, "/dirs": true, "/dir/other": true, "/anywhere": true},
			dirs:    map[string]bool{"/dir": true, "/dirs": true},
		},
		next: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			called = true
		}),
	}

	for _, tc := range []struct{ method, src, dst string }{
		{"MOVE", "/dir/sub", "/dir"},
		{"MOVE", "/dir/sub", "/dir/"},
		{"MOVE", "/dir", "/dir"},
		{"MOVE", "/dir", "/dir/sub"},
		{"MOVE", "/", "/anywhere"},
		{"COPY", "/dir/sub", "/dir"},
		{"COPY", "/dir", "/dir/sub"},
	} {
		called = false
		req := httptest.NewRequest(tc.method, "http://x"+tc.src, nil)
		req.Header.Set("Destination", "http://x"+tc.dst)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		assert.Equal(t, http.StatusForbidden, w.Code, "%s %s -> %s", tc.method, tc.src, tc.dst)
		assert.False(t, called)
	}

	for _, tc := range []struct{ method, src, dst, depth string }{
		{"COPY", "/dir/sub", "/dir/other", ""},
		{"COPY", "/dirs", "/dir", ""},
		{"COPY", "/dir", "/dir/sub", "0"},
	} {
		called = false
		req := httptest.NewRequest(tc.method, "http://x"+tc.src, nil)
		req.Header.Set("Destination", "http://x"+tc.dst)
		if tc.depth != "" {
			req.Header.Set("Depth", tc.depth)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		assert.True(t, called, "%s %s -> %s depth=%q", tc.method, tc.src, tc.dst, tc.depth)
	}

	// a source that fails to stat must not reach the handler either — the
	// destination would be deleted before the operation fails anyway; only
	// confirmed absence is a 404
	errFs := copyMoveGuardHandler{
		fs:   &stubDavFs{errPaths: map[string]bool{"/broken": true}},
		next: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { called = true }),
	}
	for _, tc := range []struct {
		method, src, dst string
		want             int
	}{
		{"MOVE", "/missing", "/dir", http.StatusNotFound},
		{"COPY", "/missing", "/dir", http.StatusNotFound},
		{"MOVE", "/broken", "/dir", http.StatusInternalServerError},
	} {
		called = false
		req := httptest.NewRequest(tc.method, "http://x"+tc.src, nil)
		req.Header.Set("Destination", "http://x"+tc.dst)
		w := httptest.NewRecorder()
		errFs.ServeHTTP(w, req)
		assert.Equal(t, tc.want, w.Code, "%s %s -> %s", tc.method, tc.src, tc.dst)
		assert.False(t, called)
	}
}

// MOVE or COPY under a missing collection is a 409: the webdav handler would
// only report the failed Mkdir or Rename as 403.
func TestCopyMoveGuardHandler_MissingDestParent(t *testing.T) {
	called := false
	h := copyMoveGuardHandler{
		fs: &stubDavFs{
			present:  map[string]bool{"/dir": true, "/dir/sub": true, "/file": true},
			dirs:     map[string]bool{"/dir": true},
			errPaths: map[string]bool{"/broken": true},
		},
		next: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { called = true }),
	}

	for _, tc := range []struct {
		method, src, dst string
		want             int
	}{
		{"MOVE", "/dir/sub", "http://x/missing/sub", http.StatusConflict},
		{"COPY", "/dir/sub", "http://x/missing/sub", http.StatusConflict},
		{"COPY", "/dir", "http://x/missing/deep/dir", http.StatusConflict},
		{"MOVE", "/dir/sub", "http://x/file/sub", http.StatusConflict}, // parent is a file
		{"MOVE", "/dir/sub", "http://x/broken/sub", http.StatusInternalServerError},
		{"COPY", "/dir/sub", "http://x/dir/other", 0},   // parent exists
		{"MOVE", "/dir/sub", "http://x/moved", 0},       // destination at the root
		{"MOVE", "/dir/sub", "http://y/missing/sub", 0}, // foreign host is a 502, not ours to judge
		{"MOVE", "/dir/sub", "missing/sub", 0},          // a relative destination fails downstream
	} {
		called = false
		req := httptest.NewRequest(tc.method, "http://x"+tc.src, nil)
		req.Header.Set("Destination", tc.dst)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if tc.want == 0 {
			assert.True(t, called, "%s %s -> %s", tc.method, tc.src, tc.dst)
		} else {
			assert.Equal(t, tc.want, w.Code, "%s %s -> %s", tc.method, tc.src, tc.dst)
			assert.False(t, called)
		}
	}
}

// A file copied or moved onto a collection URL is created at the name without
// the slash: OpenFile refuses "name/" only after the collection is removed.
func TestCopyMoveGuardHandler_FileOntoCollectionURL(t *testing.T) {
	var got string
	h := copyMoveGuardHandler{
		fs: &stubDavFs{present: map[string]bool{"/f": true, "/d": true}, dirs: map[string]bool{"/d": true}},
		next: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			got = r.Header.Get("Destination")
		}),
	}
	for _, tc := range []struct{ method, src, dst, want string }{
		{"COPY", "/f", "/coll/", "http://x/coll"},
		{"MOVE", "/f", "/coll/", "http://x/coll"},
		{"COPY", "/f", "/a%20b/", "http://x/a%20b"},
		{"COPY", "/f", "/coll", "http://x/coll"},
		{"COPY", "/d", "/coll/", "http://x/coll/"},
	} {
		got = ""
		req := httptest.NewRequest(tc.method, "http://x"+tc.src, nil)
		req.Header.Set("Destination", "http://x"+tc.dst)
		h.ServeHTTP(httptest.NewRecorder(), req)
		assert.Equal(t, tc.want, got, "%s %s -> %s", tc.method, tc.src, tc.dst)
	}
}

// Through webdav.Handler, an overwriting COPY of a file onto a collection URL
// replaces the collection with the file; without the destination rewrite the
// collection is already gone when OpenFile("coll/", O_CREATE) is refused.
func TestCopyMoveGuardHandler_FileOntoCollection_EndToEnd(t *testing.T) {
	ctx := context.Background()
	fs := slashedCreateFS{FileSystem: webdav.NewMemFS()}
	put := func(name, data string) {
		w, err := fs.OpenFile(ctx, name, os.O_RDWR|os.O_CREATE, 0644)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write([]byte(data)); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := fs.Mkdir(ctx, "/coll", 0755); err != nil {
		t.Fatal(err)
	}
	put("/coll/inner.txt", "inner")
	put("/src.txt", "data")

	h := copyMoveGuardHandler{
		fs: fs,
		next: &webdav.Handler{
			FileSystem: fs,
			LockSystem: webdav.NewMemLS(),
		},
	}
	copySrc := func(overwrite string) *httptest.ResponseRecorder {
		req := httptest.NewRequest("COPY", "http://x/src.txt", nil)
		req.Header.Set("Destination", "http://x/coll/")
		req.Header.Set("Overwrite", overwrite)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w
	}

	w := copySrc("F")
	assert.Equal(t, http.StatusPreconditionFailed, w.Code)
	if fi, err := fs.Stat(ctx, "/coll"); assert.NoError(t, err) {
		assert.True(t, fi.IsDir())
	}
	_, err := fs.Stat(ctx, "/coll/inner.txt")
	assert.NoError(t, err)

	w = copySrc("T")
	assert.Equal(t, http.StatusNoContent, w.Code)
	if fi, err := fs.Stat(ctx, "/coll"); assert.NoError(t, err) {
		assert.False(t, fi.IsDir())
	}
	r, err := fs.OpenFile(ctx, "/coll", os.O_RDONLY, 0)
	if assert.NoError(t, err) {
		data, err := io.ReadAll(r)
		assert.NoError(t, err)
		assert.Equal(t, "data", string(data))
	}
	_, err = fs.Stat(ctx, "/coll/inner.txt")
	assert.Error(t, err)
}

// slashedCreateFS mimics the filer-backed fs: creating a file at a name ending
// in "/" is refused, which x/net/webdav only reaches after the overwritten
// destination has already been removed.
type slashedCreateFS struct {
	webdav.FileSystem
}

func (f slashedCreateFS) OpenFile(ctx context.Context, name string, flag int, perm os.FileMode) (webdav.File, error) {
	if flag&os.O_CREATE != 0 && strings.HasSuffix(name, "/") {
		return nil, os.ErrInvalid
	}
	return f.FileSystem.OpenFile(ctx, name, flag, perm)
}

type stubDavFs struct {
	webdav.FileSystem
	present  map[string]bool
	dirs     map[string]bool
	errPaths map[string]bool
}

// OpenFile serves every collection as empty, for the guard's look for
// encrypted files below a COPY source
func (f *stubDavFs) OpenFile(ctx context.Context, name string, flag int, perm os.FileMode) (webdav.File, error) {
	return webdav.NewMemFS().OpenFile(ctx, "/", os.O_RDONLY, 0)
}

func (f *stubDavFs) Stat(_ context.Context, name string) (os.FileInfo, error) {
	if f.errPaths[path.Clean(name)] {
		return nil, fmt.Errorf("filer unavailable")
	}
	if f.present[path.Clean(name)] {
		fi := &FileInfo{name: path.Base(name)}
		if f.dirs[path.Clean(name)] {
			fi.isDirectory = true
		}
		return fi, nil
	}
	return nil, os.ErrNotExist
}

// A PUT onto a folder must not delete the folder to make room for the file.
// Without an Overwrite header a MOVE replaces an existing destination, as
// COPY already does.
func TestCopyMoveGuardHandler_MoveWithoutOverwriteHeader(t *testing.T) {
	ctx := context.Background()
	fs := webdav.NewMemFS()
	for name, data := range map[string]string{"/a.txt": "a", "/b.txt": "b"} {
		f, err := fs.OpenFile(ctx, name, os.O_RDWR|os.O_CREATE, 0644)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write([]byte(data)); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}
	h := copyMoveGuardHandler{
		fs:   fs,
		next: &webdav.Handler{FileSystem: fs, LockSystem: webdav.NewMemLS()},
	}
	req := httptest.NewRequest("MOVE", "http://x/a.txt", nil)
	req.Header.Set("Destination", "http://x/b.txt")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	assert.Equal(t, http.StatusNoContent, w.Code)
	r, err := fs.OpenFile(ctx, "/b.txt", os.O_RDONLY, 0)
	if assert.NoError(t, err) {
		data, err := io.ReadAll(r)
		assert.NoError(t, err)
		assert.Equal(t, "a", string(data))
	}
	_, err = fs.Stat(ctx, "/a.txt")
	assert.True(t, os.IsNotExist(err))
}

// An Overwrite header with an empty first value is present, not missing, so
// the default must not overwrite it — a later explicit F forbids the move.
func TestCopyMoveGuardHandler_MoveEmptyOverwriteValue(t *testing.T) {
	ctx := context.Background()
	fs := webdav.NewMemFS()
	for name, data := range map[string]string{"/a.txt": "a", "/b.txt": "b"} {
		f, err := fs.OpenFile(ctx, name, os.O_RDWR|os.O_CREATE, 0644)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write([]byte(data)); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}
	h := copyMoveGuardHandler{
		fs:   fs,
		next: &webdav.Handler{FileSystem: fs, LockSystem: webdav.NewMemLS()},
	}
	req := httptest.NewRequest("MOVE", "http://x/a.txt", nil)
	req.Header.Set("Destination", "http://x/b.txt")
	req.Header["Overwrite"] = []string{"", "F"}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	assert.Equal(t, http.StatusPreconditionFailed, w.Code)
	r, err := fs.OpenFile(ctx, "/b.txt", os.O_RDONLY, 0)
	if assert.NoError(t, err) {
		data, err := io.ReadAll(r)
		assert.NoError(t, err)
		assert.Equal(t, "b", string(data))
	}
}

// An overwriting MOVE of a collection onto a non-empty collection removes the
// destination: the deferred rename only merges over an empty one, so this
// case parks the target aside and deletes it once the move has landed.
func TestCopyMoveGuardHandler_MoveDirOntoNonEmptyDir(t *testing.T) {
	ctx := context.Background()
	fs := webdav.NewMemFS()
	put := func(name, data string) {
		f, err := fs.OpenFile(ctx, name, os.O_RDWR|os.O_CREATE, 0644)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write([]byte(data)); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := fs.Mkdir(ctx, "/src", 0755); err != nil {
		t.Fatal(err)
	}
	put("/src/s.txt", "s")
	if err := fs.Mkdir(ctx, "/dst", 0755); err != nil {
		t.Fatal(err)
	}
	put("/dst/d.txt", "d")

	h := copyMoveGuardHandler{
		fs:   fs,
		next: &webdav.Handler{FileSystem: fs, LockSystem: webdav.NewMemLS()},
	}
	req := httptest.NewRequest("MOVE", "http://x/src", nil)
	req.Header.Set("Destination", "http://x/dst")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	assert.Equal(t, http.StatusNoContent, w.Code)
	_, err := fs.Stat(ctx, "/dst/d.txt")
	assert.True(t, os.IsNotExist(err))
	if r, err := fs.OpenFile(ctx, "/dst/s.txt", os.O_RDONLY, 0); assert.NoError(t, err) {
		data, err := io.ReadAll(r)
		assert.NoError(t, err)
		assert.Equal(t, "s", string(data))
	}
	_, err = fs.Stat(ctx, "/src")
	assert.True(t, os.IsNotExist(err))
}

// An overwriting MOVE of a collection onto an empty collection keeps the
// deferred path: the destination survives if the rename itself fails.
func TestCopyMoveGuardHandler_MoveDirOntoEmptyDirKeepsDestinationOnFailure(t *testing.T) {
	ctx := context.Background()
	mem := webdav.NewMemFS()
	if err := mem.Mkdir(ctx, "/src", 0755); err != nil {
		t.Fatal(err)
	}
	if err := mem.Mkdir(ctx, "/dst", 0755); err != nil {
		t.Fatal(err)
	}
	fs := failRenameFS{mem}
	h := copyMoveGuardHandler{
		fs:   fs,
		next: &webdav.Handler{FileSystem: fs, LockSystem: webdav.NewMemLS()},
	}
	req := httptest.NewRequest("MOVE", "http://x/src", nil)
	req.Header.Set("Destination", "http://x/dst")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	assert.Equal(t, http.StatusForbidden, w.Code)
	if fi, err := mem.Stat(ctx, "/dst"); assert.NoError(t, err) {
		assert.True(t, fi.IsDir())
	}
}

type failRenameFS struct {
	webdav.FileSystem
}

func (f failRenameFS) Rename(context.Context, string, string) error {
	return fmt.Errorf("rename refused")
}

type failPairRenameFS struct {
	webdav.FileSystem
	oldName, newName string
}

func (f failPairRenameFS) Rename(ctx context.Context, oldName, newName string) error {
	if oldName == f.oldName && newName == f.newName {
		return fmt.Errorf("rename refused")
	}
	return f.FileSystem.Rename(ctx, oldName, newName)
}

// A MOVE of a collection onto a non-empty collection whose rename is refused
// (cross-collection moves, bucket targets) must bring the destination back:
// it is only parked aside while the winning rename runs.
func TestCopyMoveGuardHandler_MoveDirOntoNonEmptyDirRestoresOnRenameFailure(t *testing.T) {
	ctx := context.Background()
	mem := webdav.NewMemFS()
	put := func(name, data string) {
		f, err := mem.OpenFile(ctx, name, os.O_RDWR|os.O_CREATE, 0644)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write([]byte(data)); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := mem.Mkdir(ctx, "/src", 0755); err != nil {
		t.Fatal(err)
	}
	put("/src/s.txt", "s")
	if err := mem.Mkdir(ctx, "/dst", 0755); err != nil {
		t.Fatal(err)
	}
	put("/dst/d.txt", "d")

	fs := failPairRenameFS{mem, "/src", "/dst"}
	h := copyMoveGuardHandler{
		fs:   fs,
		next: &webdav.Handler{FileSystem: fs, LockSystem: webdav.NewMemLS()},
	}
	req := httptest.NewRequest("MOVE", "http://x/src", nil)
	req.Header.Set("Destination", "http://x/dst")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	assert.Equal(t, http.StatusForbidden, w.Code)
	if r, err := mem.OpenFile(ctx, "/dst/d.txt", os.O_RDONLY, 0); assert.NoError(t, err) {
		data, err := io.ReadAll(r)
		assert.NoError(t, err)
		assert.Equal(t, "d", string(data))
		r.Close()
	}
	if r, err := mem.OpenFile(ctx, "/src/s.txt", os.O_RDONLY, 0); assert.NoError(t, err) {
		r.Close()
	}
	root, err := mem.OpenFile(ctx, "/", os.O_RDONLY, 0)
	if assert.NoError(t, err) {
		entries, err := root.Readdir(-1)
		assert.NoError(t, err)
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			names = append(names, e.Name())
		}
		assert.ElementsMatch(t, []string{"src", "dst"}, names)
	}
}

type cancelingRenameFS struct {
	webdav.FileSystem
	cancel           context.CancelFunc
	oldName, newName string
}

func (f cancelingRenameFS) Rename(ctx context.Context, oldName, newName string) error {
	if oldName == f.oldName && newName == f.newName {
		f.cancel()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return f.FileSystem.Rename(ctx, oldName, newName)
}

// A client disconnect cancels the request context mid-move; restoring the
// parked destination runs under a detached context, so the destination is
// not left under its hidden name.
func TestDeferredDeleteFS_RestoreSurvivesCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	mem := webdav.NewMemFS()
	put := func(name, data string) {
		f, err := mem.OpenFile(ctx, name, os.O_RDWR|os.O_CREATE, 0644)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write([]byte(data)); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := mem.Mkdir(ctx, "/src", 0755); err != nil {
		t.Fatal(err)
	}
	put("/src/s.txt", "s")
	if err := mem.Mkdir(ctx, "/dst", 0755); err != nil {
		t.Fatal(err)
	}
	put("/dst/d.txt", "d")

	fs := deferredDeleteFS{
		FileSystem: cancelingRenameFS{mem, cancel, "/src", "/dst"},
		dst:        "/dst",
	}
	err := fs.Rename(ctx, "/src", "/dst")
	assert.ErrorIs(t, err, context.Canceled)
	if r, err := mem.OpenFile(context.Background(), "/dst/d.txt", os.O_RDONLY, 0); assert.NoError(t, err) {
		data, err := io.ReadAll(r)
		assert.NoError(t, err)
		assert.Equal(t, "d", string(data))
		r.Close()
	}
}

// A MOVE whose rename fails must leave the existing destination in place:
// the delete is deferred into the rename, which replaces atomically.
func TestCopyMoveGuardHandler_MoveKeepsDestinationOnRenameFailure(t *testing.T) {
	ctx := context.Background()
	mem := webdav.NewMemFS()
	for name, data := range map[string]string{"/a.txt": "a", "/b.txt": "b"} {
		f, err := mem.OpenFile(ctx, name, os.O_RDWR|os.O_CREATE, 0644)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write([]byte(data)); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}
	fs := failRenameFS{mem}
	h := copyMoveGuardHandler{
		fs:   fs,
		next: &webdav.Handler{FileSystem: fs, LockSystem: webdav.NewMemLS()},
	}
	req := httptest.NewRequest("MOVE", "http://x/a.txt", nil)
	req.Header.Set("Destination", "http://x/b.txt")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	assert.Equal(t, http.StatusForbidden, w.Code)
	r, err := mem.OpenFile(ctx, "/b.txt", os.O_RDONLY, 0)
	if assert.NoError(t, err) {
		data, err := io.ReadAll(r)
		assert.NoError(t, err)
		assert.Equal(t, "b", string(data))
	}
}

func TestWebDavFileSystem_OpenFile_DoesNotReplaceFolder(t *testing.T) {
	filer := &deleteRecordingFiler{existing: &filer_pb.Entry{
		Name:        "sub",
		IsDirectory: true,
		Attributes:  &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755)},
	}}
	filerAddr := startFakeWebDavFiler(t, filer)
	fs := &WebDavFileSystem{option: &WebDavOption{
		Filer:          filerAddr,
		GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
	}}

	_, err := fs.OpenFile(context.Background(), "/dir/sub", os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0644)
	assert.Equal(t, os.ErrExist, err)
	assert.Nil(t, filer.req)
}

// putOutcomeFS mimics the filer-backed fs: creating over an existing name
// marks the request's PUT outcome as a replace.
type putOutcomeFS struct {
	webdav.FileSystem
}

func (f putOutcomeFS) OpenFile(ctx context.Context, name string, flag int, perm os.FileMode) (webdav.File, error) {
	if flag&os.O_CREATE != 0 {
		if _, err := f.FileSystem.Stat(ctx, name); err == nil {
			if outcome, ok := ctx.Value(putOutcomeKey{}).(*putOutcome); ok {
				outcome.replaced = true
			}
		}
	}
	return f.FileSystem.OpenFile(ctx, name, flag, perm)
}

func TestCopyMoveGuardHandler_PutStatus(t *testing.T) {
	fs := putOutcomeFS{FileSystem: webdav.NewMemFS()}
	h := copyMoveGuardHandler{
		fs:   fs,
		next: &webdav.Handler{FileSystem: fs, LockSystem: webdav.NewMemLS()},
	}
	put := func(body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest("PUT", "http://x/a.txt", strings.NewReader(body))
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w
	}
	assert.Equal(t, http.StatusCreated, put("one").Code)
	w := put("two")
	assert.Equal(t, http.StatusNoContent, w.Code)
	assert.Empty(t, w.Body.String(), "a 204 carries no body")
}

// A partial PUT must not be stored as the whole file.
func TestPutContentRange(t *testing.T) {
	for _, c := range []struct {
		contentRange string
		emptyBody    bool
		chunked      bool
		status       int
	}{
		{contentRange: "bytes 0-2/3", status: http.StatusNoContent},
		{contentRange: "bytes 0-2/3", chunked: true, status: http.StatusNoContent},
		{contentRange: "bytes 0-9/10", chunked: true, status: http.StatusMethodNotAllowed},
		{contentRange: "bytes 0-1/2", chunked: true, status: http.StatusMethodNotAllowed},
		{contentRange: "bytes 10-12/13", status: http.StatusBadRequest},
		{contentRange: "bytes 10-12/13", chunked: true, status: http.StatusBadRequest},
		{contentRange: "bytes 0-2/13", status: http.StatusBadRequest},
		{contentRange: "bytes 0-2/13", chunked: true, status: http.StatusBadRequest},
		{contentRange: "bytes 2-4/3", status: http.StatusBadRequest},
		{contentRange: "bytes 0-2/*", status: http.StatusBadRequest},
		{contentRange: "bytes 0-2/*", chunked: true, status: http.StatusBadRequest},
		{contentRange: "bytes */3", status: http.StatusBadRequest},
		{contentRange: "bytes 0--6/-5", chunked: true, status: http.StatusBadRequest},
		{contentRange: "bytes 0--1/0", chunked: true, status: http.StatusMethodNotAllowed},
		{contentRange: "bytes 0--1/0", emptyBody: true, status: http.StatusNoContent},
		{contentRange: "bytes 0--1/0", emptyBody: true, chunked: true, status: http.StatusNoContent},
		{contentRange: "bytes 0-2/abc", chunked: true, status: http.StatusBadRequest},
	} {
		filer := newUploadFiler(t)
		filer.existing = map[string]*filer_pb.Entry{"/f": {Name: "f", Attributes: &filer_pb.FuseAttributes{FileMode: 0644}}}
		filer.files = map[string]bool{"/f": true}
		fs := newTestDavFS(t, filer)
		fs.option.MaxMB = 1
		body := "abc"
		if c.emptyBody {
			body = ""
		}
		req := httptest.NewRequest("PUT", "/f", strings.NewReader(body))
		if c.chunked {
			req.ContentLength = -1
		}
		req.Header.Set("Content-Range", c.contentRange)
		rec := httptest.NewRecorder()
		davHandler(fs).ServeHTTP(rec, req)
		if stored := filer.req != nil; rec.Code != c.status || stored != (c.status == http.StatusNoContent) {
			t.Errorf("Content-Range %q (chunked %v) = %d (stored %v), want %d", c.contentRange, c.chunked, rec.Code, stored, c.status)
		}
	}
}

// The 204 comes from the filer's create: replacing an existing entry (at
// Close for a file the open found) flags the request context, a fresh create
// does not.
func TestWebDavFileSystem_OpenFile_PutOutcomeFlag(t *testing.T) {
	filer := &createRecordingFiler{files: map[string]bool{"/old.txt": true}}
	filerAddr := startFakeWebDavFiler(t, filer)
	fs := &WebDavFileSystem{option: &WebDavOption{
		Filer:          filerAddr,
		GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		MaxMB:          1,
	}}

	open := func(name string) bool {
		outcome := &putOutcome{}
		ctx := context.WithValue(context.Background(), putOutcomeKey{}, outcome)
		f, err := fs.OpenFile(ctx, name, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0644)
		assert.NoError(t, err)
		if f != nil {
			assert.NoError(t, f.Close())
		}
		return outcome.replaced
	}

	assert.True(t, open("/old.txt"))
	assert.False(t, open("/new.txt"))
	assert.True(t, open("/new.txt"), "a PUT over the entry the first create made is a replace")
}

type renameRecordingFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	req  *filer_pb.AtomicRenameEntryRequest
	dirs map[string]bool // folders that exist, by full path
}

func (f *renameRecordingFiler) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if f.dirs[string(util.NewFullPath(req.Directory, req.Name))] {
		return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{
			Name:        req.Name,
			IsDirectory: true,
			Attributes:  &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755)},
		}}, nil
	}
	if req.Name != "file.txt" {
		return nil, filer_pb.ErrNotFound
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{Name: "file.txt", Attributes: &filer_pb.FuseAttributes{}}}, nil
}

func (f *renameRecordingFiler) AtomicRenameEntry(_ context.Context, req *filer_pb.AtomicRenameEntryRequest) (*filer_pb.AtomicRenameEntryResponse, error) {
	f.req = req
	return &filer_pb.AtomicRenameEntryResponse{}, nil
}

// MOVE of a file onto an existing folder removes the folder, then renames onto "/dir/coll/".
func TestWebDavFileSystem_Rename_FileOntoSlashedPath(t *testing.T) {
	filer := &renameRecordingFiler{dirs: map[string]bool{"/dir": true}}
	filerAddr := startFakeWebDavFiler(t, filer)
	fs := &WebDavFileSystem{option: &WebDavOption{
		Filer:          filerAddr,
		GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
	}}

	assert.NoError(t, fs.Rename(context.Background(), "/dir/file.txt", "/dir/coll/"))
	if assert.NotNil(t, filer.req) {
		assert.Equal(t, "/dir", filer.req.NewDirectory)
		assert.Equal(t, "coll", filer.req.NewName)
	}
}

// MOVE to a missing destination folder must fail before the rename: the filer
// grows any missing parents itself, so an unchecked call would create them.
func TestWebDavFileSystem_Rename_MissingDestParent(t *testing.T) {
	filer := &renameRecordingFiler{dirs: map[string]bool{"/dir": true}}
	filerAddr := startFakeWebDavFiler(t, filer)
	fs := &WebDavFileSystem{option: &WebDavOption{
		Filer:          filerAddr,
		GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
	}}

	assert.ErrorIs(t, fs.Rename(context.Background(), "/dir/file.txt", "/missing/moved.txt"), os.ErrNotExist)
	assert.ErrorIs(t, fs.Rename(context.Background(), "/dir/nothere.txt", "/dir/file2.txt"), os.ErrNotExist)
	assert.Nil(t, filer.req)

	assert.NoError(t, fs.Rename(context.Background(), "/dir/file.txt", "/dir/moved.txt"))
	assert.NotNil(t, filer.req)
}

func TestWebDavBasicAuth(t *testing.T) {
	ws, err := NewWebDavServer(&WebDavOption{Filer: "127.0.0.1:1", CacheDir: t.TempDir(), BasicAuth: security.NewBasicAuth("alice", "secret")})
	if err != nil {
		t.Fatal(err)
	}
	auth, ok := ws.Handler.(basicAuthHandler)
	if !ok {
		t.Fatalf("handler %T does not check Basic Auth", ws.Handler)
	}
	reached := 0
	auth.next = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { reached++ })

	for _, creds := range [][2]string{{}, {"alice", "wrong"}, {"bob", "secret"}} {
		req := httptest.NewRequest("PROPFIND", "/buckets/", nil)
		if creds[0] != "" {
			req.SetBasicAuth(creds[0], creds[1])
		}
		rec := httptest.NewRecorder()
		auth.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized || rec.Header().Get("WWW-Authenticate") == "" {
			t.Fatalf("credentials %q: got %d %q, want 401 with a Basic challenge", creds, rec.Code, rec.Header().Get("WWW-Authenticate"))
		}
	}
	if reached != 0 {
		t.Fatalf("an unauthenticated request reached WebDAV")
	}

	req := httptest.NewRequest("PROPFIND", "/buckets/", nil)
	req.SetBasicAuth("alice", "secret")
	auth.ServeHTTP(httptest.NewRecorder(), req)
	if reached != 1 {
		t.Fatalf("valid credentials did not reach WebDAV")
	}

	open, err := NewWebDavServer(&WebDavOption{Filer: "127.0.0.1:1", CacheDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := open.Handler.(basicAuthHandler); ok {
		t.Fatalf("Basic Auth is on without a password")
	}
}

// cutBody is a PUT body that runs atStart before its first byte, sends data,
// then runs atEnd while the upload is still open and ends with err: io.EOF
// for a whole body, another error for a client that went away
type cutBody struct {
	data    string
	atStart func()
	atEnd   func()
	err     error
}

func (b *cutBody) Read(p []byte) (int, error) {
	if b.atStart != nil {
		b.atStart()
		b.atStart = nil
	}
	if b.data != "" {
		n := copy(p, b.data)
		b.data = b.data[n:]
		return n, nil
	}
	if b.atEnd != nil {
		b.atEnd()
		b.atEnd = nil
	}
	return 0, b.err
}

// A PUT cut short replaces nothing: a replaced file stays as it was, a new
// one keeps the bytes that arrived, without the client's mtime, unless
// another writer stored over it meanwhile. The old file stays in place until
// a replacing PUT completes.
func TestPutCutShortKeepsOnlyWhatCannotLoseData(t *testing.T) {
	const ocMtime = 1577836800
	big := strings.Repeat("x", 1<<20+10) // crosses a buffer flush
	cut := io.ErrUnexpectedEOF
	for _, tc := range []struct {
		name     string
		existing bool
		body     string
		err      error
		storeAt  func(*cutBody) *func() // another writer stores the path at that moment
		wantCode int
		wantSize int64 // size of the entry committed; -1 for none
		// chunks the PUT saved but did not store, which it deletes
		wantDeleted []string
	}{
		{name: "replace cut short", existing: true, body: "new-part", err: cut, wantCode: http.StatusMethodNotAllowed, wantSize: -1},
		{name: "replace cut short after a flush", existing: true, body: big, err: cut, wantCode: http.StatusMethodNotAllowed, wantSize: -1, wantDeleted: []string{uploadFid(1)}},
		{name: "replace completes", existing: true, body: "new-file", err: io.EOF, wantCode: http.StatusNoContent, wantSize: 8},
		{name: "new file cut short", body: "new-part", err: cut, wantCode: http.StatusMethodNotAllowed, wantSize: 8},
		{name: "new file cut short after a flush", body: big, err: cut, wantCode: http.StatusMethodNotAllowed, wantSize: int64(len(big))},
		{name: "new file cut before any byte", body: "", err: cut, wantCode: http.StatusMethodNotAllowed, wantSize: 0},
		{name: "new file stored over meanwhile", body: big, err: cut, storeAt: func(b *cutBody) *func() { return &b.atEnd }, wantCode: http.StatusMethodNotAllowed, wantSize: -1, wantDeleted: []string{uploadFid(1)}},
		{name: "new file stored over before its first byte", body: big, err: cut, storeAt: func(b *cutBody) *func() { return &b.atStart }, wantCode: http.StatusMethodNotAllowed, wantSize: -1, wantDeleted: []string{uploadFid(1)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			filer := newUploadFiler(t)
			filer.existing = map[string]*filer_pb.Entry{}
			if tc.existing {
				filer.files = map[string]bool{"/f.txt": true}
				filer.existing["/f.txt"] = &filer_pb.Entry{
					Name:       "f.txt",
					Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 3, Mtime: 1000},
					Chunks:     []*filer_pb.FileChunk{{FileId: "1,01", Size: 3}},
				}
			}
			body := &cutBody{data: tc.body, err: tc.err, atEnd: func() {
				if tc.existing && filer.req != nil {
					t.Error("the old file was replaced before the body arrived")
				}
			}}
			if tc.storeAt != nil {
				*tc.storeAt(body) = func() {
					filer.existing["/f.txt"] = &filer_pb.Entry{
						Name:       "f.txt",
						CommitTsNs: 7,
						Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 3},
						Chunks:     []*filer_pb.FileChunk{{FileId: "9,09", Size: 3}},
					}
				}
			}
			volume := startDeleteRecordingVolume(t, filer)
			fs := newTestDavFS(t, filer)
			fs.option.MaxMB = 1
			start := time.Now().Unix()
			req := httptest.NewRequest("PUT", "/f.txt", body)
			req.Header.Set("X-OC-Mtime", fmt.Sprint(ocMtime))
			rec := httptest.NewRecorder()
			davHandler(fs).ServeHTTP(rec, req)

			assert.Equal(t, tc.wantCode, rec.Code)
			assert.ElementsMatch(t, tc.wantDeleted, volume.fileIds())
			committed := filer.updated
			if tc.existing && filer.req != nil {
				committed = filer.req.Entry
			}
			if tc.wantSize < 0 {
				assert.Nil(t, committed, "committed an entry")
				return
			}
			if !assert.NotNil(t, committed, "committed no entry") {
				return
			}
			assert.EqualValues(t, tc.wantSize, committed.Attributes.FileSize)
			if tc.wantSize > 0 {
				assert.Equal(t, util.Md5([]byte(tc.body[:tc.wantSize])), committed.Attributes.Md5)
			}
			if tc.err == io.EOF {
				assert.EqualValues(t, ocMtime, committed.Attributes.Mtime)
			} else {
				assert.GreaterOrEqual(t, committed.Attributes.Mtime, start, "kept the client's mtime")
			}
		})
	}
}

// a file stored over an interrupted new file's placeholder while its tail
// uploads is not overwritten by the bytes that arrived
func TestPutCutShortNewFileStoredOverDuringTheCommit(t *testing.T) {
	filer := newUploadFiler(t)
	filer.existing = map[string]*filer_pb.Entry{}
	filer.beforeUpdate = func() {
		filer.existing["/f.txt"] = &filer_pb.Entry{Name: "f.txt", CommitTsNs: 7, Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 3}}
	}
	volume := startDeleteRecordingVolume(t, filer)
	fs := newTestDavFS(t, filer)
	fs.option.MaxMB = 1
	body := &cutBody{data: strings.Repeat("x", 1<<20+10), err: io.ErrUnexpectedEOF}
	rec := httptest.NewRecorder()
	davHandler(fs).ServeHTTP(rec, httptest.NewRequest("PUT", "/f.txt", body))

	assert.Equal(t, http.StatusMethodNotAllowed, rec.Code)
	assert.Nil(t, filer.updated, "stored the bytes that arrived over the other writer's file")
	assert.ElementsMatch(t, []string{uploadFid(1), uploadFid(2)}, volume.fileIds())
}

// appearingFiler stores /f.txt as another writer just before the first create
type appearingFiler struct {
	*uploadFiler
	stored bool
}

func (f *appearingFiler) CreateEntry(ctx context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	if !f.stored {
		f.stored = true
		f.files["/f.txt"] = true
		f.existing["/f.txt"] = &filer_pb.Entry{Name: "f.txt", CommitTsNs: 7, Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 3}}
	}
	return f.uploadFiler.CreateEntry(ctx, req)
}

// unseenFiler's lookups miss /f.txt while its creates find the name taken
type unseenFiler struct {
	createRecordingFiler
	creates int
}

func (f *unseenFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if req.Name == "f.txt" {
		return nil, filer_pb.ErrNotFound
	}
	return f.createRecordingFiler.LookupDirectoryEntry(ctx, req)
}

func (f *unseenFiler) CreateEntry(ctx context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	f.creates++
	return f.createRecordingFiler.CreateEntry(ctx, req)
}

// a create that keeps finding the name its lookup missed retries once
func TestOpenFileCreateRetriesATakenNameOnce(t *testing.T) {
	filer := &unseenFiler{createRecordingFiler: createRecordingFiler{dirs: map[string]bool{"/": true}, files: map[string]bool{"/f.txt": true}}}
	fs := &WebDavFileSystem{option: &WebDavOption{
		Filer:          startFakeWebDavFiler(t, filer),
		GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
	}}

	_, err := fs.OpenFile(context.Background(), "/f.txt", os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0644)
	assert.ErrorIs(t, err, os.ErrExist)
	assert.Equal(t, 2, filer.creates)
}

// a file stored between the PUT's lookup and its create is replaced only
// when the body arrives in full
func TestPutNewFileStoredBeforeTheCreate(t *testing.T) {
	for _, tc := range []struct {
		err      error
		wantCode int
	}{
		{err: io.ErrUnexpectedEOF, wantCode: http.StatusMethodNotAllowed},
		{err: io.EOF, wantCode: http.StatusNoContent},
	} {
		t.Run(fmt.Sprint(tc.err), func(t *testing.T) {
			filer := &appearingFiler{uploadFiler: newUploadFiler(t)}
			filer.files = map[string]bool{}
			filer.existing = map[string]*filer_pb.Entry{}
			rec := httptest.NewRecorder()
			davHandler(newTestDavFS(t, filer)).ServeHTTP(rec, httptest.NewRequest("PUT", "/f.txt", &cutBody{data: "new", err: tc.err}))

			assert.Equal(t, tc.wantCode, rec.Code)
			if tc.err == io.EOF {
				assert.False(t, filer.req.OExcl, "the replace was not stored")
				assert.EqualValues(t, 3, filer.req.Entry.Attributes.FileSize)
			} else {
				assert.True(t, filer.req.OExcl, "the other writer's file was replaced")
				assert.Nil(t, filer.updated, "stored the bytes that arrived over the other writer's file")
			}
		})
	}
}

// a file deleted while its replacement arrives is stored again, and the PUT
// answers for what it stored
func TestPutReplaceOfAFileDeletedMeanwhile(t *testing.T) {
	filer := newUploadFiler(t)
	filer.files = map[string]bool{"/f.txt": true}
	filer.existing = map[string]*filer_pb.Entry{"/f.txt": {Name: "f.txt", Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 3}}}
	body := &cutBody{data: "new", err: io.EOF, atEnd: func() {
		delete(filer.files, "/f.txt")
		delete(filer.existing, "/f.txt")
	}}
	rec := httptest.NewRecorder()
	davHandler(newTestDavFS(t, filer)).ServeHTTP(rec, httptest.NewRequest("PUT", "/f.txt", body))

	assert.Equal(t, http.StatusCreated, rec.Code)
	if assert.NotNil(t, filer.req) {
		assert.EqualValues(t, 3, filer.req.Entry.Attributes.FileSize)
	}
}

// a replace whose last flush fails stores nothing and deletes the chunk
// flushed before it
func TestPutReplaceLastFlushFails(t *testing.T) {
	filer := newUploadFiler(t)
	filer.files = map[string]bool{"/f.txt": true}
	filer.existing = map[string]*filer_pb.Entry{"/f.txt": {Name: "f.txt", Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 3}}}
	uploads := 0
	volumeHTTP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n, _ := io.Copy(io.Discard, r.Body)
		if uploads++; uploads > 1 {
			http.Error(w, "refused", http.StatusBadRequest)
			return
		}
		fmt.Fprintf(w, `{"size":%d}`, n)
	}))
	t.Cleanup(volumeHTTP.Close)
	filer.volume = strings.TrimPrefix(volumeHTTP.URL, "http://")
	volume := startDeleteRecordingVolume(t, filer)
	fs := newTestDavFS(t, filer)
	fs.option.MaxMB = 1
	body := strings.NewReader(strings.Repeat("x", 1<<20+10)) // crosses a buffer flush
	rec := httptest.NewRecorder()
	davHandler(fs).ServeHTTP(rec, httptest.NewRequest("PUT", "/f.txt", body))

	assert.Equal(t, http.StatusMethodNotAllowed, rec.Code)
	assert.Nil(t, filer.req, "replaced the file")
	assert.Equal(t, []string{uploadFid(1)}, volume.fileIds())
}

// a replacing PUT that Close refuses to store stores nothing and deletes the
// chunks it saved; a folder deleted while the body arrived is not brought
// back by the create at Close
func TestPutReplaceRefusedAtClose(t *testing.T) {
	big := strings.Repeat("x", 1<<20+10) // crosses a buffer flush
	for _, tc := range []struct {
		name    string
		change  func(*uploadFiler)
		refused bool // the filer refuses the create at Close
	}{
		{name: "folder deleted", change: func(f *uploadFiler) { delete(f.dirs, "/d") }},
		{name: "file replaced by a folder", refused: true, change: func(f *uploadFiler) {
			delete(f.existing, "/d/f.txt")
			delete(f.files, "/d/f.txt")
			f.dirs["/d/f.txt"] = true
		}},
		{name: "file locked", change: func(f *uploadFiler) {
			f.existing["/d/f.txt"].Extended = map[string][]byte{s3_constants.ExtLegalHoldKey: []byte(s3_constants.LegalHoldOn)}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			filer := newUploadFiler(t)
			filer.dirs["/d"] = true
			filer.files = map[string]bool{"/d/f.txt": true}
			filer.existing = map[string]*filer_pb.Entry{"/d/f.txt": {
				Name:       "f.txt",
				Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 3},
			}}
			volume := startDeleteRecordingVolume(t, filer)
			fs := newTestDavFS(t, filer)
			fs.option.MaxMB = 1
			body := &cutBody{data: big, err: io.EOF, atEnd: func() { tc.change(filer) }}
			rec := httptest.NewRecorder()
			davHandler(fs).ServeHTTP(rec, httptest.NewRequest("PUT", "/d/f.txt", body))

			assert.Equal(t, http.StatusMethodNotAllowed, rec.Code)
			if tc.refused {
				assert.True(t, filer.dirs["/d/f.txt"], "the create at Close stored the file")
			} else {
				assert.Nil(t, filer.req, "the create at Close stored the file")
			}
			assert.ElementsMatch(t, []string{uploadFid(1), uploadFid(2)}, volume.fileIds())
		})
	}
}

// A lock taken while Close uploads a manifest still refuses the commit, and
// the manifest goes with the chunk the open flushed
func TestCloseRefusesALockTakenDuringTheManifestUpload(t *testing.T) {
	stub := newUploadFiler(t)
	existing := &filer_pb.Entry{Name: "f.txt", Attributes: &filer_pb.FuseAttributes{FileMode: 0644}}
	for i := 1; i <= filer.SmallChunkManifestBatch; i++ {
		existing.Chunks = append(existing.Chunks, &filer_pb.FileChunk{FileId: fmt.Sprintf("1,%x", i), Offset: int64(i), Size: 1})
	}
	existing.Attributes.FileSize = uint64(len(existing.Chunks) + 1)
	stub.existing = map[string]*filer_pb.Entry{"/f.txt": existing}
	uploads := 0
	volumeHTTP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n, _ := io.Copy(io.Discard, r.Body)
		if uploads++; uploads == 2 { // the manifest, after the flushed chunk
			existing.Extended = map[string][]byte{s3_constants.ExtLegalHoldKey: []byte(s3_constants.LegalHoldOn)}
		}
		fmt.Fprintf(w, `{"size":%d}`, n)
	}))
	t.Cleanup(volumeHTTP.Close)
	stub.volume = strings.TrimPrefix(volumeHTTP.URL, "http://")
	volume := startDeleteRecordingVolume(t, stub)
	fs := newTestDavFS(t, stub)
	fs.option.MaxMB = 1

	f, err := fs.OpenFile(context.Background(), "/f.txt", os.O_RDWR, 0644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	assert.Error(t, f.Close())
	assert.Equal(t, 2, uploads)
	assert.Nil(t, stub.updated, "Close stored the file under a legal hold")
	assert.ElementsMatch(t, []string{uploadFid(1), uploadFid(2)}, volume.fileIds())
}

// deleteRecordingVolume is a volume server's gRPC side that records the
// chunks deleted from it
type deleteRecordingVolume struct {
	volume_server_pb.UnimplementedVolumeServerServer
	mu      sync.Mutex
	deleted []string
}

func (v *deleteRecordingVolume) BatchDelete(_ context.Context, req *volume_server_pb.BatchDeleteRequest) (*volume_server_pb.BatchDeleteResponse, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.deleted = append(v.deleted, req.FileIds...)
	resp := &volume_server_pb.BatchDeleteResponse{}
	for _, id := range req.FileIds {
		resp.Results = append(resp.Results, &volume_server_pb.DeleteResult{FileId: id, Status: http.StatusAccepted})
	}
	return resp, nil
}

func (v *deleteRecordingVolume) fileIds() []string {
	v.mu.Lock()
	defer v.mu.Unlock()
	return append([]string(nil), v.deleted...)
}

// startDeleteRecordingVolume serves the gRPC side of filer's stand-in volume
// server, which its volume lookups then report
func startDeleteRecordingVolume(t *testing.T, filer *uploadFiler) *deleteRecordingVolume {
	t.Helper()
	volume, port := serveDeleteRecordingVolume(t)
	filer.volumeGrpcPort = port
	return volume
}

// serveDeleteRecordingVolume serves a deleteRecordingVolume on a free port
func serveDeleteRecordingVolume(t *testing.T) (*deleteRecordingVolume, uint32) {
	t.Helper()
	volume := &deleteRecordingVolume{}
	port := serveGrpc(t, func(srv *grpc.Server) { volume_server_pb.RegisterVolumeServerServer(srv, volume) })
	return volume, uint32(port)
}

// x/net closes the file after a failed write too; what the buffer still
// holds must not replace the old file
func TestPutWriteFailureKeepsOldFile(t *testing.T) {
	committed := false
	f := &WebDavFile{
		replacing: true,
		bufWriter: buffered_writer.NewBufferedWriteCloser(4),
		entry:     &filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{}},
	}
	flushes := 0
	f.bufWriter.FlushFunc = func([]byte, int64) error {
		if flushes++; flushes == 1 {
			return fmt.Errorf("volume unavailable")
		}
		return nil
	}
	f.bufWriter.CloseFunc = func() error {
		committed = true
		return nil
	}
	if _, err := f.Write([]byte("abcd")); err == nil {
		t.Fatal("the write did not fail")
	}
	assert.Error(t, f.Close())
	assert.False(t, committed, "a failed upload replaced the old file")
}

// readRecordingFS records which paths webdav reads content from.
type readRecordingFS struct {
	webdav.FileSystem
	mu   sync.Mutex
	read []string
}

func (f *readRecordingFS) OpenFile(ctx context.Context, name string, flag int, perm os.FileMode) (webdav.File, error) {
	file, err := f.FileSystem.OpenFile(ctx, name, flag, perm)
	if err != nil {
		return nil, err
	}
	return readRecordingFile{File: file, fs: f, name: name}, nil
}

type readRecordingFile struct {
	webdav.File
	fs   *readRecordingFS
	name string
}

func (f readRecordingFile) Read(p []byte) (int, error) {
	f.fs.mu.Lock()
	f.fs.read = append(f.fs.read, f.name)
	f.fs.mu.Unlock()
	return f.File.Read(p)
}

// PROPFIND answers DAV:getcontenttype from the entry: the stored MIME type,
// else the extension, else application/octet-stream. Reading each listed file
// to sniff its type costs a filer lookup and a volume read per file.
func TestPropfindContentTypeWithoutReadingFiles(t *testing.T) {
	inline := func(name, mimeType string) *filer_pb.Entry {
		content := []byte("plain text, which sniffing would call text/plain")
		return &filer_pb.Entry{Name: name, Content: content, Attributes: &filer_pb.FuseAttributes{
			FileMode: 0644, FileSize: uint64(len(content)), Mime: mimeType,
		}}
	}
	dir := &filer_pb.Entry{Name: "b", IsDirectory: true}
	fs, _ := newWebDavLockFS(t, map[string]*filer_pb.Entry{
		"/buckets/b":           dir,
		"/buckets/b/":          dir, // the fake filer has no trailing-slash lookup
		"/buckets/b/stored":    inline("stored", "image/png"),
		"/buckets/b/data.txt":  inline("data.txt", "application/json"),
		"/buckets/b/notes.txt": inline("notes.txt", ""),
		"/buckets/b/blob":      inline("blob", ""),
		"/buckets/b/odd":       inline("odd", "a&b</D:getcontenttype><x>"),
		"/buckets/b/sub":       {Name: "sub", IsDirectory: true},
	})
	rec := &readRecordingFS{FileSystem: fs}
	h := listedEntriesHandler{next: &webdav.Handler{FileSystem: rec, LockSystem: webdav.NewMemLS()}}

	req := httptest.NewRequest("PROPFIND", "/buckets/b/", nil)
	req.Header.Set("Depth", "1")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusMultiStatus {
		t.Fatalf("PROPFIND status %d: %s", w.Code, w.Body)
	}

	var ms struct {
		Responses []struct {
			Href        string `xml:"href"`
			ContentType string `xml:"propstat>prop>getcontenttype"`
		} `xml:"response"`
	}
	if err := xml.Unmarshal(w.Body.Bytes(), &ms); err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, r := range ms.Responses {
		if r.ContentType != "" {
			got[r.Href] = r.ContentType
		}
	}
	want := map[string]string{
		"/buckets/b/stored":    "image/png",
		"/buckets/b/data.txt":  "application/json", // the stored type wins over the extension
		"/buckets/b/notes.txt": "text/plain; charset=utf-8",
		"/buckets/b/blob":      "application/octet-stream",
		"/buckets/b/odd":       "a&b</D:getcontenttype><x>", // escaped on the wire
	}
	assert.Equal(t, want, got, "folders carry no getcontenttype")

	rec.mu.Lock()
	defer rec.mu.Unlock()
	assert.Empty(t, rec.read, "PROPFIND read file content")
}

// GET answers the Content-Type PROPFIND reports as DAV:getcontenttype
// (RFC 4918 15.5) instead of http.ServeContent's guess from the extension
// or the first bytes.
func TestGetContentTypeMatchesPropfind(t *testing.T) {
	inline := func(name, mimeType string) *filer_pb.Entry {
		content := []byte("plain text, which sniffing would call text/plain")
		return &filer_pb.Entry{Name: name, Content: content, Attributes: &filer_pb.FuseAttributes{
			FileMode: 0644, FileSize: uint64(len(content)), Mime: mimeType,
		}}
	}
	fs, _ := newWebDavLockFS(t, map[string]*filer_pb.Entry{
		"/buckets/b/stored":    inline("stored", "image/png"),
		"/buckets/b/data.txt":  inline("data.txt", "application/json"),
		"/buckets/b/notes.txt": inline("notes.txt", ""),
		"/buckets/b/blob":      inline("blob", ""),
		"/buckets/b/odd":       inline("odd", "a&b<x>"),
	})
	h := listedEntriesHandler{next: copyMoveGuardHandler{
		fs:   fs,
		next: &webdav.Handler{FileSystem: fs, LockSystem: webdav.NewMemLS()},
	}}

	for name, want := range map[string]string{
		"/buckets/b/stored":    "image/png",
		"/buckets/b/data.txt":  "application/json",
		"/buckets/b/notes.txt": "text/plain; charset=utf-8",
		"/buckets/b/blob":      "application/octet-stream",
		"/buckets/b/odd":       "a&b<x>",
	} {
		req := httptest.NewRequest("PROPFIND", name, nil)
		req.Header.Set("Depth", "0")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		var ms struct {
			ContentType string `xml:"response>propstat>prop>getcontenttype"`
		}
		if err := xml.Unmarshal(w.Body.Bytes(), &ms); err != nil {
			t.Fatalf("PROPFIND %s: %v: %s", name, err, w.Body)
		}
		assert.Equal(t, want, ms.ContentType, "PROPFIND %s", name)

		for _, method := range []string{"GET", "HEAD"} {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest(method, name, nil))
			if w.Code != http.StatusOK {
				t.Fatalf("%s %s status %d: %s", method, name, w.Code, w.Body)
			}
			assert.Equal(t, want, w.Header().Get("Content-Type"), "%s %s", method, name)
		}
	}
}

// A browser shows a stored file as it is typed, but runs no script in it.
func TestGetSandboxesStoredPages(t *testing.T) {
	entries := make(map[string]*filer_pb.Entry)
	policies := make(map[string]string)
	for _, tc := range []struct{ name, mimeType, policy string }{
		{"page.html", "", "sandbox"},
		{"page.pdf", "text/html", "sandbox"},
		{"image.svg", "image/svg+xml", "sandbox"},
		{"blob", "", "sandbox"},
		{"list.pdf", "application/pdf, text/html", "sandbox"},
		{"doc.pdf", "", ""},
		{"doc", "application/pdf", ""},
		{"scan", "Application/PDF; charset=binary", ""},
		{"lists.pdf", "application/pdf; a=b, text/html", "sandbox"},
	} {
		name := "/buckets/b/" + tc.name
		entries[name] = &filer_pb.Entry{Name: tc.name, Content: []byte("<p>x</p>"), Attributes: &filer_pb.FuseAttributes{
			FileMode: 0644, FileSize: 8, Mime: tc.mimeType,
		}}
		policies[name] = tc.policy
	}
	fs, _ := newWebDavLockFS(t, entries)
	h := copyMoveGuardHandler{fs: fs, next: &webdav.Handler{FileSystem: fs, LockSystem: webdav.NewMemLS()}}
	for name, policy := range policies {
		for _, method := range []string{"GET", "HEAD", "POST"} {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest(method, name, nil))
			assert.Equal(t, http.StatusOK, w.Code, "%s %s", method, name)
			assert.Equal(t, policy, w.Result().Header.Get("Content-Security-Policy"), "%s %s", method, name)
			assert.Equal(t, "nosniff", w.Result().Header.Get("X-Content-Type-Options"), "%s %s", method, name)
		}
	}
}

type afterOpenFS struct {
	webdav.FileSystem
	afterOpen func()
}

func (f afterOpenFS) OpenFile(ctx context.Context, name string, flag int, perm os.FileMode) (webdav.File, error) {
	file, err := f.FileSystem.OpenFile(ctx, name, flag, perm)
	f.afterOpen()
	return file, err
}

// A file replaced after OpenFile looked it up is served with the type of the
// bytes GET sends, not the one OpenFile saw.
func TestGetContentTypeFromServedEntry(t *testing.T) {
	entry := func(content, mimeType string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: "blob", Content: []byte(content), Attributes: &filer_pb.FuseAttributes{
			FileMode: 0644, FileSize: uint64(len(content)), Mime: mimeType,
		}}
	}
	fs, fake := newWebDavLockFS(t, map[string]*filer_pb.Entry{"/buckets/b/blob": entry(`{"old":1}`, "application/json")})
	replacing := afterOpenFS{FileSystem: fs, afterOpen: func() {
		fake.mu.Lock()
		fake.entries["/buckets/b/blob"] = entry("<p>new</p>", "text/html")
		fake.mu.Unlock()
	}}
	h := copyMoveGuardHandler{fs: fs, next: &webdav.Handler{FileSystem: replacing, LockSystem: webdav.NewMemLS()}}

	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/buckets/b/blob", nil))
	assert.Equal(t, "<p>new</p>", w.Body.String())
	assert.Equal(t, "text/html", w.Header().Get("Content-Type"))
}

// A GET takes its size, ETag and type from the entry whose bytes it sends,
// even when the file is replaced after it was opened.
func TestGetServesOneVersion(t *testing.T) {
	entry := func(content, mimeType string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: "blob", Content: []byte(content), Attributes: &filer_pb.FuseAttributes{
			FileMode: 0644, FileSize: uint64(len(content)), Mime: mimeType,
		}}
	}
	const old = `{"old":1}`
	fs, fake := newWebDavLockFS(t, map[string]*filer_pb.Entry{"/buckets/b/blob": entry(old, "application/json")})
	header := http.Header{}
	f, err := contentTypeFS{FileSystem: fs, header: header}.OpenFile(context.Background(), "/buckets/b/blob", os.O_RDONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	fake.mu.Lock()
	fake.entries["/buckets/b/blob"] = entry("<p>a longer replacement</p>", "text/html")
	fake.mu.Unlock()

	fi, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	etag, _ := fi.(webdav.ETager).ETag(context.Background())
	size, _ := f.Seek(0, io.SeekEnd)
	f.Seek(0, io.SeekStart)
	body, _ := io.ReadAll(f)

	assert.Equal(t, "application/json", header.Get("Content-Type"))
	assert.Equal(t, int64(len(old)), fi.Size())
	assert.Equal(t, int64(len(old)), size)
	assert.Equal(t, `"`+util.Md5String([]byte(old))+`"`, etag)
	assert.Equal(t, old, string(body))
}

// A file gone by the time GET loads the entry it serves answers 404.
func TestGetFileRemovedAfterOpen(t *testing.T) {
	fs, fake := newWebDavLockFS(t, map[string]*filer_pb.Entry{
		"/buckets/b/blob": {Name: "blob", Content: []byte("x"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 1}},
	})
	removing := afterOpenFS{FileSystem: fs, afterOpen: func() {
		fake.mu.Lock()
		delete(fake.entries, "/buckets/b/blob")
		fake.mu.Unlock()
	}}
	h := copyMoveGuardHandler{fs: fs, next: &webdav.Handler{FileSystem: removing, LockSystem: webdav.NewMemLS()}}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/buckets/b/blob", nil))
	assert.Equal(t, http.StatusNotFound, w.Code)
}

// one PROPFIND must not walk the whole tree: Depth infinity on a
// collection is refused (RFC 4918 9.1) and a missing Depth lists one level
func TestPropfindDepth(t *testing.T) {
	fs, _ := newWebDavLockFS(t, map[string]*filer_pb.Entry{
		"/buckets/b/d":       {Name: "d", IsDirectory: true},
		"/buckets/b/d/f.txt": {Name: "f.txt"},
	})
	h := davHandler(fs)
	propfindDepth := func(name, depth string) *httptest.ResponseRecorder {
		req := httptest.NewRequest("PROPFIND", name, nil)
		if depth != "" {
			req.Header.Set("Depth", depth)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	if rec := propfindDepth("/buckets/b", "infinity"); rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "<D:propfind-finite-depth/>") {
		t.Fatalf("Depth infinity = %d %q, want 403 with propfind-finite-depth", rec.Code, rec.Body.String())
	}
	// below the request, f.txt is the only grandchild
	for _, depth := range []string{"", "1"} {
		rec := propfindDepth("/buckets/b", depth)
		if body := rec.Body.String(); rec.Code != http.StatusMultiStatus || !strings.Contains(body, "<D:href>/buckets/b/d/</D:href>") || strings.Contains(body, "f.txt") {
			t.Errorf("Depth %q = %d, want /buckets/b and its children only:\n%s", depth, rec.Code, body)
		}
	}
	if rec := propfindDepth("/buckets/b", "0"); rec.Code != http.StatusMultiStatus || strings.Contains(rec.Body.String(), "/buckets/b/d/") {
		t.Errorf("Depth 0 = %d, want /buckets/b only:\n%s", rec.Code, rec.Body.String())
	}
	// on a file infinity is Depth 0, so there is nothing to refuse
	if rec := propfindDepth("/buckets/b/d/f.txt", "infinity"); rec.Code != http.StatusMultiStatus || strings.Count(rec.Body.String(), "<D:href>") != 1 {
		t.Errorf("Depth infinity on a file = %d, want 207", rec.Code)
	}
	if rec := propfindDepth("/buckets/b/nope", "infinity"); rec.Code != http.StatusNotFound {
		t.Errorf("Depth infinity on a missing path = %d, want 404", rec.Code)
	}

	// infinity never reaches webdav.Handler; a failed Stat stops the request
	var passed string
	guard := copyMoveGuardHandler{
		fs:   &stubDavFs{present: map[string]bool{"/f": true}, errPaths: map[string]bool{"/broken": true}},
		next: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { passed = r.Header.Get("Depth") }),
	}
	for name, want := range map[string]string{"/f": "0", "/missing": "0", "/broken": ""} {
		req := httptest.NewRequest("PROPFIND", name, nil)
		req.Header.Set("Depth", "infinity")
		passed = ""
		rec := httptest.NewRecorder()
		guard.ServeHTTP(rec, req)
		if passed != want {
			t.Errorf("Depth infinity on %s passed on Depth %q, want %q", name, passed, want)
		}
		if want == "" && rec.Code != http.StatusInternalServerError {
			t.Errorf("Depth infinity on %s = %d, want 500", name, rec.Code)
		}
	}
}

// racingPutFiler keeps one file, /f.txt, with commit stamps like the filer's.
// Its failAt-th chunk upload fails; when the PUT then removes the entry it
// created, another writer stores the path at once.
type racingPutFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	volume              string // host:port of the stand-in volume server
	volumeGrpcPort      uint32
	failAt              int
	deleteFails         bool // removing the PUT's entry fails, and no one stores the path
	noEvent             bool // creates answer without the metadata event
	unstamped           bool // creates answer with an entry without its commit stamp
	mu                  sync.Mutex
	stored              *filer_pb.Entry
	stamp               int64
	assigns             int
	creates             int
	updates             int
	unconditionalDelete bool
}

func (f *racingPutFiler) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if req.Directory == "/" && req.Name == "" || req.Directory == "" && req.Name == "/" {
		return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755)}}}, nil
	}
	if req.Directory != "/" || req.Name != "f.txt" || f.stored == nil {
		return nil, filer_pb.ErrNotFound
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: proto.Clone(f.stored).(*filer_pb.Entry)}, nil
}

func (f *racingPutFiler) store(entry *filer_pb.Entry) *filer_pb.Entry {
	f.stamp++
	f.stored = proto.Clone(entry).(*filer_pb.Entry)
	f.stored.CommitTsNs = f.stamp
	// like the filer, an entry stored without an inode gets one derived from
	// its path and Crtime
	if a := f.stored.GetAttributes(); a != nil && a.Inode == 0 {
		a.Inode = util.FullPath("/f.txt").AsInode(a.Crtime)
	}
	return f.stored
}

func (f *racingPutFiler) CreateEntry(_ context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.creates++
	if req.OExcl && f.stored != nil {
		return &filer_pb.CreateEntryResponse{Error: "entry already exists", ErrorCode: filer_pb.FilerError_ENTRY_ALREADY_EXISTS}, nil
	}
	if f.stored.GetIsDirectory() && !req.Entry.IsDirectory {
		return &filer_pb.CreateEntryResponse{Error: "existing entry is a directory", ErrorCode: filer_pb.FilerError_EXISTING_IS_DIRECTORY}, nil
	}
	for _, c := range req.GetCondition().GetClauses() {
		if c.GetKind() == filer_pb.WriteCondition_IF_ENTRY_EQUAL && !proto.Equal(c.GetExpectedEntry(), f.stored) {
			return &filer_pb.CreateEntryResponse{Error: "precondition failed", ErrorCode: filer_pb.FilerError_PRECONDITION_FAILED}, nil
		}
	}
	var old *filer_pb.Entry
	if f.stored != nil {
		old = proto.Clone(f.stored).(*filer_pb.Entry)
	}
	stored := f.store(req.Entry)
	if f.noEvent {
		return &filer_pb.CreateEntryResponse{}, nil
	}
	created := proto.Clone(stored).(*filer_pb.Entry)
	if f.unstamped {
		created.CommitTsNs = 0
	}
	return &filer_pb.CreateEntryResponse{MetadataEvent: &filer_pb.SubscribeMetadataResponse{
		EventNotification: &filer_pb.EventNotification{OldEntry: old, NewEntry: created},
	}}, nil
}

func (f *racingPutFiler) UpdateEntry(_ context.Context, req *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.updates++
	if f.stored == nil {
		return nil, status.Errorf(codes.NotFound, "not found /f.txt")
	}
	for _, c := range req.GetCondition().GetClauses() {
		if c.GetKind() == filer_pb.WriteCondition_IF_ENTRY_EQUAL && !proto.Equal(c.GetExpectedEntry(), f.stored) {
			return nil, status.Errorf(codes.FailedPrecondition, "/f.txt changed")
		}
	}
	f.store(req.Entry)
	return &filer_pb.UpdateEntryResponse{}, nil
}

func (f *racingPutFiler) DeleteEntry(_ context.Context, _ *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.unconditionalDelete = true
	return &filer_pb.DeleteEntryResponse{Error: "unexpected unconditional DeleteEntry"}, nil
}

func (f *racingPutFiler) ObjectTransaction(_ context.Context, req *filer_pb.ObjectTransactionRequest) (*filer_pb.ObjectTransactionResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.deleteFails {
		return &filer_pb.ObjectTransactionResponse{Error: "filer unavailable"}, nil
	}
	clauses := req.GetCondition().GetClauses()
	if len(clauses) != 1 || clauses[0].GetKind() != filer_pb.WriteCondition_IF_ENTRY_EQUAL {
		return &filer_pb.ObjectTransactionResponse{Error: "missing IF_ENTRY_EQUAL"}, nil
	}
	if f.stored == nil || !proto.Equal(clauses[0].GetExpectedEntry(), f.stored) {
		return &filer_pb.ObjectTransactionResponse{Error: "precondition failed", ErrorCode: filer_pb.FilerError_PRECONDITION_FAILED}, nil
	}
	f.stored = nil
	// the other writer's PUT lands between this removal and the Close
	f.store(&filer_pb.Entry{Name: "f.txt", Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 5}, Content: []byte("other")})
	return &filer_pb.ObjectTransactionResponse{}, nil
}

func (f *racingPutFiler) AssignVolume(context.Context, *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.assigns++
	if f.assigns == f.failAt {
		return nil, status.Error(codes.PermissionDenied, "volume write failed")
	}
	return &filer_pb.AssignVolumeResponse{FileId: uploadFid(f.assigns), Location: &filer_pb.Location{Url: f.volume}}, nil
}

func (f *racingPutFiler) LookupVolume(_ context.Context, req *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	resp := &filer_pb.LookupVolumeResponse{LocationsMap: map[string]*filer_pb.Locations{}}
	for _, vid := range req.VolumeIds {
		resp.LocationsMap[vid] = &filer_pb.Locations{Locations: []*filer_pb.Location{{Url: f.volume, GrpcPort: f.volumeGrpcPort}}}
	}
	return resp, nil
}

func newRacingPutFS(t *testing.T, failAt int) (*WebDavFileSystem, *racingPutFiler, *deleteRecordingVolume) {
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n, _ := io.Copy(io.Discard, r.Body)
		fmt.Fprintf(w, `{"size":%d}`, n)
	}))
	t.Cleanup(volume.Close)
	deletes, port := serveDeleteRecordingVolume(t)
	filer := &racingPutFiler{volume: strings.TrimPrefix(volume.URL, "http://"), volumeGrpcPort: port, failAt: failAt}
	return &WebDavFileSystem{option: &WebDavOption{
		Filer:          startFakeWebDavFiler(t, filer),
		GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		MaxMB:          1,
	}}, filer, deletes
}

// A write after a failed upload fails too, instead of uploading the
// buffer again and carrying on with a gap in the file.
func TestWriteAfterFailedUploadFails(t *testing.T) {
	fs, filer, _ := newRacingPutFS(t, 1)
	f, err := fs.OpenFile(context.Background(), "/f.txt", os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(make([]byte, 512<<10)); err != nil {
		t.Fatal(err)
	}
	// flushes the buffered 512 KiB, which fails
	if _, err := f.Write(make([]byte, 768<<10)); err == nil {
		t.Fatal("the first upload was to fail")
	}
	if n, err := f.Write([]byte("more")); err == nil || n != 0 {
		t.Errorf("Write after a failed upload = %d, %v; want an error", n, err)
	}
	if err := f.Close(); err == nil {
		t.Error("Close after a failed upload succeeded")
	}
	if filer.assigns != 1 || filer.updates != 0 {
		t.Errorf("after the failed upload: %d more upload(s), %d commit(s); want none", filer.assigns-1, filer.updates)
	}
}

// A PUT whose chunk upload failed is over: closing it must neither upload
// the buffer again nor commit, over the file another writer stored meanwhile,
// and the chunks it stored before the failure go.
func TestPutFailedUploadKeepsOtherWritersFile(t *testing.T) {
	// 2.5 MiB arrives in pieces and crosses two buffer flushes
	body := strings.Repeat("0123456789abcdef", 160*1024)
	for _, tc := range []struct {
		name        string
		failAt      int
		deleteFails bool
		wantDeleted []string
	}{
		{"first chunk fails", 1, false, nil},
		{"second chunk fails", 2, false, []string{uploadFid(1)}},
		// the empty entry the PUT created stays; nothing is uploaded into it
		{"removing the entry fails", 2, true, []string{uploadFid(1)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, filer, volume := newRacingPutFS(t, tc.failAt)
			filer.deleteFails = tc.deleteFails
			rec := httptest.NewRecorder()
			davHandler(fs).ServeHTTP(rec, httptest.NewRequest("PUT", "/f.txt", strings.NewReader(body)))

			if rec.Code < 400 {
				t.Errorf("PUT with a failed chunk upload = %d, want an error", rec.Code)
			}
			if filer.assigns != tc.failAt {
				t.Errorf("the PUT uploaded %d more chunk(s) after the failed one", filer.assigns-tc.failAt)
			}
			if filer.updates != 0 {
				t.Errorf("the failed PUT committed its entry")
			}
			if got := string(filer.stored.GetContent()); !tc.deleteFails && got != "other" {
				t.Errorf("stored /f.txt = %d chunks, %d bytes; want the other writer's file", len(filer.stored.GetChunks()), filer.stored.GetAttributes().GetFileSize())
			}
			assert.False(t, filer.unconditionalDelete, "cleanup must not send an unconditional DeleteEntry")
			assert.ElementsMatch(t, tc.wantDeleted, volume.fileIds(), "chunks deleted")
		})
	}
}

type realFilerWithFailAssign struct {
	*FilerServer
	assignErr error
}

func (f *realFilerWithFailAssign) AssignVolume(context.Context, *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
	return nil, f.assignErr
}

// Exercise placeholder cleanup against a real FilerServer so the entry
// CreateEntry returns in its metadata event is verified to match FindEntry
// under IF_ENTRY_EQUAL, and a concurrent replacement is preserved.
func TestPutFailedUploadPlaceholderWithRealFiler(t *testing.T) {
	for _, tc := range []struct {
		name       string
		replace    bool
		wantExists bool
		wantData   string
	}{
		{"untouched placeholder removed", false, false, ""},
		{"replaced file kept", true, true, "other"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, store := newTxnTestServer(t, map[string]*filer.Entry{
				"/": {Attr: filer.Attr{Mode: os.ModeDir | 0755}},
			})
			addr := startFakeWebDavFiler(t, &realFilerWithFailAssign{
				FilerServer: server,
				assignErr:   status.Error(codes.FailedPrecondition, "no writable volumes"),
			})
			fs := &WebDavFileSystem{option: &WebDavOption{
				Filer:          addr,
				GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
				MaxMB:          0,
			}}
			f, err := fs.OpenFile(context.Background(), "/f.txt", os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0644)
			if err != nil {
				t.Fatal(err)
			}
			if tc.replace {
				resp, err := server.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{
					Directory: "/",
					Entry: &filer_pb.Entry{
						Name:       "f.txt",
						Content:    []byte("other"),
						Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 5},
					},
				})
				if err != nil || resp.GetError() != "" {
					t.Fatalf("concurrent create: %v %q", err, resp.GetError())
				}
			}
			_, err = f.Write([]byte("data"))
			assert.Error(t, err)

			entry, findErr := store.FindEntry(context.Background(), "/f.txt")
			if tc.wantExists {
				if assert.NoError(t, findErr) {
					assert.Equal(t, tc.wantData, string(entry.Content))
				}
			} else {
				assert.ErrorIs(t, findErr, filer_pb.ErrNotFound)
			}
		})
	}
}

// A file a PUT creates is written into the entry it created, and stored with
// a create at Close, as a replace is. Another writer that stores the path
// between the create and the first write must not have its chunks and size
// mixed into this file: the last writer wins. A path removed meanwhile is
// stored again; one that became a directory fails the PUT, and the chunks
// it uploaded go.
func TestPutCreatedFileIsWrittenIntoItsOwnEntry(t *testing.T) {
	other := &filer_pb.Entry{
		Name:       "f.txt",
		Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 8},
		Chunks:     []*filer_pb.FileChunk{{FileId: "9,0123456789", Offset: 0, Size: 8}},
	}
	dir := &filer_pb.Entry{Name: "f.txt", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755)}}
	var movedInode uint64
	for _, tc := range []struct {
		name        string
		noEvent     bool
		unstamped   bool
		meanwhile   func(*racingPutFiler)
		wantCode    int
		wantFids    []string
		wantSize    uint64
		wantDeleted []string
		cutShort    bool
		wantCreates int  // the create at open and, unless cut short, the one at Close
		newInode    bool // the file is stored at a path its placeholder left
	}{
		{name: "nothing in between", wantCode: http.StatusCreated, wantFids: []string{uploadFid(1)}, wantSize: 2, wantCreates: 2},
		{name: "another writer stores the path", meanwhile: func(f *racingPutFiler) { f.store(other) },
			wantCode: http.StatusNoContent, wantFids: []string{uploadFid(1)}, wantSize: 2, wantCreates: 2},
		{name: "another writer removes the path", meanwhile: func(f *racingPutFiler) { movedInode = f.stored.GetAttributes().GetInode(); f.stored = nil },
			wantCode: http.StatusCreated, wantFids: []string{uploadFid(1)}, wantSize: 2, wantCreates: 2, newInode: true},
		{name: "the path becomes a directory", meanwhile: func(f *racingPutFiler) { f.store(dir) },
			wantCode: http.StatusMethodNotAllowed, wantDeleted: []string{uploadFid(1)}, wantCreates: 2},
		// a body cut short is kept only over this PUT's own placeholder, by
		// a conditional update
		{name: "body cut short", cutShort: true, wantCode: http.StatusMethodNotAllowed, wantFids: []string{uploadFid(1)}, wantSize: 2, wantCreates: 1},
		{name: "body cut short after another writer stored the path", cutShort: true, meanwhile: func(f *racingPutFiler) { f.store(other) },
			wantCode: http.StatusMethodNotAllowed, wantFids: []string{"9,0123456789"}, wantSize: 8, wantCreates: 1},
		// without the stored entry the first write looks the path up, as before
		{name: "create answers without its entry", noEvent: true, wantCode: http.StatusCreated, wantFids: []string{uploadFid(1)}, wantSize: 2, wantCreates: 1},
		{name: "create answers without a commit stamp", unstamped: true, wantCode: http.StatusCreated, wantFids: []string{uploadFid(1)}, wantSize: 2, wantCreates: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, filer, volume := newRacingPutFS(t, 0)
			filer.noEvent = tc.noEvent
			filer.unstamped = tc.unstamped
			body := &cutBody{data: "AB", err: io.EOF}
			if tc.cutShort {
				body.err = io.ErrUnexpectedEOF
			}
			if tc.meanwhile != nil {
				body.atStart = func() {
					filer.mu.Lock()
					defer filer.mu.Unlock()
					tc.meanwhile(filer)
				}
			}
			rec := httptest.NewRecorder()
			davHandler(fs).ServeHTTP(rec, httptest.NewRequest("PUT", "/f.txt", body))

			assert.Equal(t, tc.wantCode, rec.Code)
			filer.mu.Lock()
			defer filer.mu.Unlock()
			var fids []string
			for _, c := range filer.stored.GetChunks() {
				fids = append(fids, c.GetFileIdString())
			}
			assert.Equal(t, tc.wantFids, fids, "chunks of the stored file")
			assert.Equal(t, tc.wantSize, filer.stored.GetAttributes().GetFileSize(), "size of the stored file")
			assert.ElementsMatch(t, tc.wantDeleted, volume.fileIds(), "chunks deleted")
			assert.Equal(t, tc.wantCreates, filer.creates, "creates")
			if tc.newInode {
				assert.NotZero(t, movedInode)
				assert.NotEqual(t, movedInode, filer.stored.GetAttributes().GetInode(), "the moved placeholder keeps its inode to itself")
			}
		})
	}
}

// PUT and DELETE are not performed when If-Match or If-None-Match fails.
func TestPutAndDeletePreconditions(t *testing.T) {
	for _, c := range []struct {
		method, path, header, value string
		status                      int
	}{
		{"PUT", "/f", "If-None-Match", "*", http.StatusPreconditionFailed},
		{"PUT", "/f", "If-None-Match", `"etag"`, http.StatusPreconditionFailed},
		{"PUT", "/f", "If-None-Match", `"other"`, http.StatusNoContent},
		{"PUT", "/f", "If-Match", `"etag"`, http.StatusNoContent},
		{"PUT", "/f", "If-Match", "*", http.StatusNoContent},
		{"PUT", "/f", "If-Match", `"other"`, http.StatusPreconditionFailed},
		{"PUT", "/new", "If-Match", "*", http.StatusPreconditionFailed},
		{"PUT", "/new", "If-None-Match", "*", http.StatusCreated},
		// two "If-None-Match: *" lines
		{"PUT", "/f", "If-None-Match", "*,*", http.StatusPreconditionFailed},
		{"PUT", "/new", "If-None-Match", "*,*", http.StatusCreated},
		{"DELETE", "/f", "If-Match", `"other"`, http.StatusPreconditionFailed},
		{"DELETE", "/f", "If-Match", `"etag"`, http.StatusNoContent},
		{"DELETE", "/f", "If-None-Match", `"etag"`, http.StatusPreconditionFailed},
		{"DELETE", "/f", "If-None-Match", `"other"`, http.StatusNoContent},
		// a folder has no entity tag, not an empty one
		{"DELETE", "/d", "If-Match", `""`, http.StatusPreconditionFailed},
	} {
		filer := newUploadFiler(t)
		md5, _ := hex.DecodeString("aabb")
		filer.existing = map[string]*filer_pb.Entry{
			"/f": {Name: "f", Attributes: &filer_pb.FuseAttributes{FileMode: 0644, Md5: md5}},
			"/d": {Name: "d", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: uint32(0755 | os.ModeDir)}},
		}
		filer.files = map[string]bool{"/f": true}
		fs := newTestDavFS(t, filer)
		fs.option.MaxMB = 1
		body := "abc"
		if c.path == "/new" {
			// this filer answers a create without the entry it stored, so a
			// conditional create is the create at open, with nothing to upload
			body = ""
		}
		req := httptest.NewRequest(c.method, c.path, strings.NewReader(body))
		req.Header.Set(c.header, strings.ReplaceAll(c.value, "etag", "aabb"))
		rec := httptest.NewRecorder()
		davHandler(fs).ServeHTTP(rec, req)
		changed := filer.req != nil || filer.delReq != nil || filer.deleted != nil
		if rec.Code != c.status || changed == (c.status == http.StatusPreconditionFailed) {
			t.Errorf("%s %s %s: %s = %d (changed %v), want %d", c.method, c.path, c.header, c.value, rec.Code, changed, c.status)
		}
	}
}

// A folder has no entity tag: only "*" matches it.
func TestPreconditionsOnAFolder(t *testing.T) {
	assert.False(t, preconditionsHold(`""`, "", true, ""), `If-Match: ""`)
	assert.True(t, preconditionsHold("", `""`, true, ""), `If-None-Match: ""`)
	assert.True(t, preconditionsHold("*", "", true, ""), "If-Match: *")
	assert.False(t, preconditionsHold("", "*", true, ""), "If-None-Match: *")
}

// Of two clients creating a file with "If-None-Match: *", one is refused, also
// when the other stores its file after the precondition was checked.
func TestPutIfNoneMatchCreatesExclusively(t *testing.T) {
	filer := &appearingFiler{uploadFiler: newUploadFiler(t)}
	filer.files = map[string]bool{}
	filer.existing = map[string]*filer_pb.Entry{}
	fs := newTestDavFS(t, filer)
	fs.option.MaxMB = 1
	req := httptest.NewRequest("PUT", "/f.txt", strings.NewReader("abc"))
	req.Header.Set("If-None-Match", "*")
	rec := httptest.NewRecorder()
	davHandler(fs).ServeHTTP(rec, req)
	if !filer.stored {
		t.Error("PUT was answered before its create")
	}
	if rec.Code != http.StatusPreconditionFailed || filer.assigned != 0 {
		t.Errorf("PUT = %d, %d chunks uploaded, want 412 and none", rec.Code, filer.assigned)
	}
}

// A PUT with If-Match or If-None-Match replaces only the file it checked: one
// another writer stored or removed while the body arrived stays, and the PUT
// answers 412.
func TestConditionalPutReplacesOnlyTheCheckedFile(t *testing.T) {
	old := &filer_pb.Entry{Name: "f.txt", Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 3}, Content: []byte("old")}
	other := &filer_pb.Entry{Name: "f.txt", Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 5}, Content: []byte("other")}
	for _, tc := range []struct {
		name, header, value string
		meanwhile           func(f *racingPutFiler)
		wantCode            int
		wantContent         string
	}{
		{name: "nothing in between", header: "If-Match", value: "etag", wantCode: http.StatusNoContent},
		{name: "another writer stores the path", header: "If-Match", value: "etag", meanwhile: func(f *racingPutFiler) { f.store(other) },
			wantCode: http.StatusPreconditionFailed, wantContent: "other"},
		{name: "another writer stores the path, If-None-Match", header: "If-None-Match", value: `"x"`, meanwhile: func(f *racingPutFiler) { f.store(other) },
			wantCode: http.StatusPreconditionFailed, wantContent: "other"},
		{name: "another writer removes the path", header: "If-Match", value: "*", meanwhile: func(f *racingPutFiler) { f.stored = nil },
			wantCode: http.StatusPreconditionFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, filer, volume := newRacingPutFS(t, 0)
			filer.store(old)
			body := &cutBody{data: "AB", err: io.EOF}
			if tc.meanwhile != nil {
				body.atStart = func() {
					filer.mu.Lock()
					defer filer.mu.Unlock()
					tc.meanwhile(filer)
				}
			}
			req := httptest.NewRequest("PUT", "/f.txt", body)
			req.Header.Set(tc.header, strings.ReplaceAll(tc.value, "etag", `"`+contentETag(old)+`"`))
			rec := httptest.NewRecorder()
			davHandler(fs).ServeHTTP(rec, req)

			assert.Equal(t, tc.wantCode, rec.Code)
			filer.mu.Lock()
			defer filer.mu.Unlock()
			if tc.wantCode == http.StatusNoContent {
				assert.Equal(t, uint64(2), filer.stored.GetAttributes().GetFileSize(), "size of the stored file")
				assert.Empty(t, volume.fileIds(), "chunks deleted")
				return
			}
			assert.Equal(t, tc.wantContent, string(filer.stored.GetContent()), "the file stored meanwhile")
			assert.ElementsMatch(t, []string{uploadFid(1)}, volume.fileIds(), "chunks deleted")
		})
	}
}

// A conditional PUT that creates the file stores its upload only over the
// placeholder it created: a file another writer stored there or a removal
// while the body arrived stays, and the PUT answers 412. An unconditional PUT
// still stores over it.
func TestConditionalPutCreatesOnlyOverItsPlaceholder(t *testing.T) {
	other := &filer_pb.Entry{Name: "f.txt", Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 5}, Content: []byte("other")}
	storeOther := func(f *racingPutFiler) { f.store(other) }
	for _, tc := range []struct {
		name, header, value string
		body                string
		meanwhile           func(f *racingPutFiler)
		wantCode            int
		wantContent         string
	}{
		{name: "nothing in between", header: "If-None-Match", value: "*", body: "AB", wantCode: http.StatusCreated},
		{name: "another writer stores the path", header: "If-None-Match", value: "*", body: "AB", meanwhile: storeOther,
			wantCode: http.StatusPreconditionFailed, wantContent: "other"},
		{name: "another writer stores the path, If-None-Match a tag", header: "If-None-Match", value: `"x"`, body: "AB", meanwhile: storeOther,
			wantCode: http.StatusPreconditionFailed, wantContent: "other"},
		{name: "another writer removes the path", header: "If-None-Match", value: "*", body: "AB", meanwhile: func(f *racingPutFiler) { f.stored = nil },
			wantCode: http.StatusPreconditionFailed},
		// an empty body stores nothing at Close: the create at open was the PUT
		{name: "empty body, another writer stores the path", header: "If-None-Match", value: "*", meanwhile: storeOther,
			wantCode: http.StatusCreated, wantContent: "other"},
		{name: "unconditional, another writer stores the path", body: "AB", meanwhile: storeOther, wantCode: http.StatusNoContent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, filer, volume := newRacingPutFS(t, 0)
			body := &cutBody{data: tc.body, err: io.EOF}
			if tc.meanwhile != nil {
				body.atStart = func() {
					filer.mu.Lock()
					defer filer.mu.Unlock()
					tc.meanwhile(filer)
				}
			}
			req := httptest.NewRequest("PUT", "/f.txt", body)
			if tc.header != "" {
				req.Header.Set(tc.header, tc.value)
			}
			rec := httptest.NewRecorder()
			davHandler(fs).ServeHTTP(rec, req)

			assert.Equal(t, tc.wantCode, rec.Code)
			filer.mu.Lock()
			defer filer.mu.Unlock()
			if tc.wantCode != http.StatusPreconditionFailed && tc.body != "" {
				assert.Equal(t, uint64(2), filer.stored.GetAttributes().GetFileSize(), "size of the stored file")
				assert.Empty(t, volume.fileIds(), "chunks deleted")
				return
			}
			if tc.wantContent == "" {
				assert.Nil(t, filer.stored, "the path removed meanwhile")
			} else {
				assert.Equal(t, tc.wantContent, string(filer.stored.GetContent()), "the file stored meanwhile")
			}
			if tc.body != "" {
				assert.ElementsMatch(t, []string{uploadFid(1)}, volume.fileIds(), "chunks deleted")
			}
		})
	}
}

// A conditional PUT whose create came back without the entry it stored, as a
// create under the filer's system log folder or on an older filer does, cannot
// tell its placeholder from a file stored over it since: it stores nothing
// and answers 412.
func TestConditionalPutWithoutItsPlaceholderStoresNothing(t *testing.T) {
	other := &filer_pb.Entry{Name: "f.txt", Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 5}, Content: []byte("other")}
	for _, tc := range []struct {
		name               string
		noEvent, unstamped bool
		storeOther         bool
	}{
		{name: "create answers without its entry", noEvent: true},
		{name: "create answers without its entry, another writer stores the path", noEvent: true, storeOther: true},
		{name: "create answers without a commit stamp, another writer stores the path", unstamped: true, storeOther: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, filer, volume := newRacingPutFS(t, 0)
			filer.noEvent, filer.unstamped = tc.noEvent, tc.unstamped
			body := &cutBody{data: "AB", err: io.EOF}
			if tc.storeOther {
				body.atStart = func() {
					filer.mu.Lock()
					defer filer.mu.Unlock()
					filer.store(other)
				}
			}
			req := httptest.NewRequest("PUT", "/f.txt", body)
			req.Header.Set("If-None-Match", "*")
			rec := httptest.NewRecorder()
			davHandler(fs).ServeHTTP(rec, req)

			assert.Equal(t, http.StatusPreconditionFailed, rec.Code)
			filer.mu.Lock()
			defer filer.mu.Unlock()
			assert.Zero(t, filer.updates, "updates")
			if tc.storeOther {
				assert.Equal(t, "other", string(filer.stored.GetContent()), "the file stored meanwhile")
			}
			assert.ElementsMatch(t, []string{uploadFid(1)}, volume.fileIds(), "chunks deleted")
		})
	}
}

// vanishingFiler loses an entry once it has been looked up
type vanishingFiler struct{ *uploadFiler }

func (f vanishingFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	resp, err := f.uploadFiler.LookupDirectoryEntry(ctx, req)
	delete(f.existing, string(util.NewFullPath(req.Directory, req.Name)))
	return resp, err
}

// A DELETE whose file is removed after its precondition was checked, before
// the delete looks it up, answers 412 for If-Match and 404 otherwise.
func TestConditionalDeleteOfAFileRemovedAfterTheCheck(t *testing.T) {
	for _, c := range []struct {
		header, value string
		status        int
	}{
		{"If-Match", "*", http.StatusPreconditionFailed},
		{"If-Match", `"aabb"`, http.StatusPreconditionFailed},
		{"If-None-Match", `"other"`, http.StatusNotFound},
	} {
		filer := newUploadFiler(t)
		md5, _ := hex.DecodeString("aabb")
		filer.existing = map[string]*filer_pb.Entry{"/f": {Name: "f", Attributes: &filer_pb.FuseAttributes{FileMode: 0644, Md5: md5}}}
		req := httptest.NewRequest("DELETE", "/f", nil)
		req.Header.Set(c.header, c.value)
		rec := httptest.NewRecorder()
		davHandler(newTestDavFS(t, vanishingFiler{filer})).ServeHTTP(rec, req)
		assert.Equal(t, c.status, rec.Code, "%s: %s", c.header, c.value)
		assert.Nil(t, filer.delReq, "unconditional delete")
		assert.Nil(t, filer.deleted, "conditional delete")
	}
}

// A DELETE with If-Match or If-None-Match deletes only the file it checked:
// one another writer stored or removed meanwhile is not deleted, and the
// DELETE answers 412.
func TestConditionalDeleteRemovesOnlyTheCheckedFile(t *testing.T) {
	for _, c := range []struct {
		name, header, value string
		meanwhile           func(f *uploadFiler)
		status              int
	}{
		{"nothing in between", "If-Match", `"aabb"`, nil, http.StatusNoContent},
		{"another writer stores the path", "If-Match", `"aabb"`, func(f *uploadFiler) {
			f.existing["/f"] = &filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{FileMode: 0644, Md5: []byte{0xcc}}}
		}, http.StatusPreconditionFailed},
		{"another writer stores the path, If-None-Match", "If-None-Match", `"other"`, func(f *uploadFiler) {
			f.existing["/f"] = &filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{FileMode: 0644, Md5: []byte{0xcc}}}
		}, http.StatusPreconditionFailed},
		{"another writer removes the path", "If-Match", "*", func(f *uploadFiler) { delete(f.existing, "/f") }, http.StatusPreconditionFailed},
	} {
		t.Run(c.name, func(t *testing.T) {
			filer := newUploadFiler(t)
			md5, _ := hex.DecodeString("aabb")
			filer.existing = map[string]*filer_pb.Entry{"/f": {Name: "f", Attributes: &filer_pb.FuseAttributes{FileMode: 0644, Md5: md5}}}
			if c.meanwhile != nil {
				filer.beforeUpdate = func() { c.meanwhile(filer) }
			}
			req := httptest.NewRequest("DELETE", "/f", nil)
			req.Header.Set(c.header, c.value)
			rec := httptest.NewRecorder()
			davHandler(newTestDavFS(t, filer)).ServeHTTP(rec, req)

			assert.Equal(t, c.status, rec.Code)
			assert.Nil(t, filer.delReq, "unconditional delete")
			if c.status == http.StatusNoContent {
				if assert.NotNil(t, filer.deleted, "conditional delete") {
					assert.True(t, filer.deleted.IsDeleteData, "the file's data is deleted")
				}
				return
			}
			assert.Nil(t, filer.deleted, "conditional delete")
		})
	}
}

func TestWebDavCacheDirectoryIsPrivate(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("no mode bits to check")
	}
	option := &WebDavOption{
		Filer: "127.0.0.1:8888", GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		CacheDir: t.TempDir(), CacheSizeMB: 1,
	}
	start := func() {
		t.Helper()
		davFs, err := NewWebDavFileSystem(option)
		assert.NoError(t, err)
		davFs.(*WebDavFileSystem).filerClient.Close()
		davFs.(*WebDavFileSystem).chunkCache.Shutdown()
	}
	start()
	made, err := filepath.Glob(filepath.Join(option.CacheDir, "*"))
	assert.NoError(t, err)
	if !assert.Len(t, made, 1) {
		return
	}
	fi, err := os.Stat(made[0])
	assert.NoError(t, err)
	assert.Equal(t, os.FileMode(0700), fi.Mode().Perm())
	files, err := os.ReadDir(made[0])
	assert.NoError(t, err)
	assert.NotEmpty(t, files)

	// a link in its place is not followed, and WebDAV goes on without it
	elsewhere := t.TempDir()
	assert.NoError(t, os.RemoveAll(made[0]))
	assert.NoError(t, os.Symlink(elsewhere, made[0]))
	start()
	files, err = os.ReadDir(elsewhere)
	assert.NoError(t, err)
	assert.Empty(t, files)
}
