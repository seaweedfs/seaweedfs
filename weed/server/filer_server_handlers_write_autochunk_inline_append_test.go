package weed_server

import (
	"bytes"
	"context"
	"crypto/fips140"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/constants"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

func TestFilerInlineAppendStaysInlineBelowLimit(t *testing.T) {
	ctx := context.Background()
	const (
		filePath = "/append.txt"
		limit    = int64(12)
	)
	oldContent := []byte("old-")
	appendContent := []byte("new-")
	store := newRenameTestStore()
	f := newRenameTestFiler(t, store)
	originalExtended := map[string][]byte{"X-Existing": []byte("preserved")}
	entry := &filer.Entry{
		FullPath: util.FullPath(filePath),
		Attr: filer.Attr{
			Mtime:    time.Unix(1, 0),
			Crtime:   time.Unix(1, 0),
			Mode:     0640,
			Uid:      123,
			Gid:      456,
			FileSize: uint64(len(oldContent)),
		},
		Extended: originalExtended,
		Content:  append([]byte(nil), oldContent...),
	}
	if err := store.InsertEntry(ctx, entry); err != nil {
		t.Fatalf("insert inline entry: %v", err)
	}

	fs := &FilerServer{
		filer: f,
		option: &FilerOption{
			SaveToFilerLimit: limit,
			MaxMB:            1,
		},
	}
	so := &operation.StorageOption{}
	r := httptest.NewRequest(http.MethodPut, filePath+"?op=append", bytes.NewReader(appendContent))
	r.ContentLength = -1 // The inline decision must be based on the stream, not Content-Length.
	r.Header.Set("Cache-Control", "max-age=60")

	fileChunks, md5Hash, chunkOffset, err, smallContent := fs.uploadRequestToChunks(
		ctx, httptest.NewRecorder(), r, r.Body, 4, "append.txt", "", -1, so,
	)
	if err != nil {
		t.Fatalf("prepare append: %v", err)
	}
	if len(fileChunks) != 0 {
		t.Fatalf("inline append uploaded %d chunks, want none", len(fileChunks))
	}
	if md5Hash == nil {
		t.Fatal("append digest is nil")
	}
	if chunkOffset != int64(len(appendContent)) {
		t.Fatalf("append size = %d, want %d", chunkOffset, len(appendContent))
	}
	if !bytes.Equal(smallContent, appendContent) {
		t.Fatalf("buffered append = %q, want %q", smallContent, appendContent)
	}

	result, err, cleanupChunks := fs.saveMetaData(ctx, r, "append.txt", "", so, 4, md5Hash.Sum(nil), fileChunks, chunkOffset, smallContent)
	if err != nil {
		t.Fatalf("save appended entry: %v", err)
	}
	if len(cleanupChunks) != 0 {
		t.Fatalf("successful append returned uncommitted chunks: %#v", cleanupChunks)
	}
	if result == nil || result.Size != int64(len(oldContent)+len(appendContent)) {
		t.Fatalf("result = %#v, want size %d", result, len(oldContent)+len(appendContent))
	}

	updated, err := f.FindEntry(ctx, util.FullPath(filePath))
	if err != nil {
		t.Fatalf("find updated entry: %v", err)
	}
	wantContent := append(append([]byte(nil), oldContent...), appendContent...)
	if !bytes.Equal(updated.Content, wantContent) {
		t.Fatalf("stored content = %q, want %q", updated.Content, wantContent)
	}
	if len(updated.Chunks) != 0 {
		t.Fatalf("stored %d chunks for below-limit append, want inline content", len(updated.Chunks))
	}
	if updated.FileSize != uint64(len(wantContent)) {
		t.Fatalf("file size = %d, want %d", updated.FileSize, len(wantContent))
	}
	if string(updated.Extended["X-Existing"]) != "preserved" {
		t.Fatalf("existing extended attribute was lost: %#v", updated.Extended)
	}
	if string(updated.Extended["Cache-Control"]) != "max-age=60" {
		t.Fatalf("request extended attribute was not saved: %#v", updated.Extended)
	}
	if _, mutated := originalExtended["Cache-Control"]; mutated {
		t.Fatalf("the original entry's extended attributes were mutated: %#v", originalExtended)
	}
	if updated.Mtime.Equal(time.Unix(1, 0)) {
		t.Fatal("mtime was not updated")
	}
}

func TestFilerInlineAppendEmptyKeepsInlineContent(t *testing.T) {
	ctx := context.Background()
	const filePath = "/append.txt"
	oldContent := []byte("old-")
	store := newRenameTestStore()
	f := newRenameTestFiler(t, store)
	if err := store.InsertEntry(ctx, &filer.Entry{
		FullPath: util.FullPath(filePath),
		Attr: filer.Attr{
			Mtime:    time.Unix(1, 0),
			Crtime:   time.Unix(1, 0),
			FileSize: uint64(len(oldContent)),
		},
		Content:  append([]byte(nil), oldContent...),
		Extended: contentDigestKeys(),
	}); err != nil {
		t.Fatalf("insert inline entry: %v", err)
	}

	// The current threshold is below the existing file size. An empty append
	// must not migrate the file merely because it is now over that threshold.
	fs := &FilerServer{filer: f, option: &FilerOption{SaveToFilerLimit: 3, MaxMB: 1}}
	r := httptest.NewRequest(http.MethodPut, filePath+"?op=append", bytes.NewReader(nil))
	fileChunks, md5Hash, chunkOffset, err, smallContent := fs.uploadRequestToChunks(
		ctx, httptest.NewRecorder(), r, r.Body, 4, "append.txt", "", 0, &operation.StorageOption{},
	)
	if err != nil {
		t.Fatalf("prepare empty append: %v", err)
	}
	if len(fileChunks) != 0 || smallContent == nil || len(smallContent) != 0 {
		t.Fatalf("empty append upload state: chunks=%d content=%#v", len(fileChunks), smallContent)
	}
	if md5Hash == nil || chunkOffset != 0 {
		t.Fatalf("empty append digest/size = %v/%d, want non-nil digest and size 0", md5Hash, chunkOffset)
	}

	if _, err, cleanupChunks := fs.saveMetaData(ctx, r, "append.txt", "", &operation.StorageOption{}, 4, md5Hash.Sum(nil), fileChunks, chunkOffset, smallContent); err != nil {
		t.Fatalf("save empty append: %v", err)
	} else if len(cleanupChunks) != 0 {
		t.Fatalf("empty append returned cleanup chunks: %#v", cleanupChunks)
	}
	updated, err := f.FindEntry(ctx, util.FullPath(filePath))
	if err != nil {
		t.Fatalf("find updated entry: %v", err)
	}
	if !bytes.Equal(updated.Content, oldContent) || len(updated.Chunks) != 0 || updated.FileSize != uint64(len(oldContent)) {
		t.Fatalf("empty append changed storage representation: content=%q chunks=%d size=%d", updated.Content, len(updated.Chunks), updated.FileSize)
	}
	requireContentDigestKeys(t, updated)
}

func contentDigestKeys() map[string][]byte {
	extended := map[string][]byte{}
	for _, key := range filer_pb.S3ContentDigestKeys {
		extended[key] = []byte("stored")
	}
	return extended
}

func requireContentDigestKeys(t *testing.T, entry *filer.Entry) {
	t.Helper()
	for _, key := range filer_pb.S3ContentDigestKeys {
		if string(entry.Extended[key]) != "stored" {
			t.Fatalf("empty write dropped %s: %q", key, entry.Extended[key])
		}
	}
}

func TestFilerInlineAppendRejectsPromotionWithoutChunkSize(t *testing.T) {
	ctx := context.Background()
	const filePath = "/append.txt"
	oldContent := []byte("old-")
	store := newRenameTestStore()
	f := newRenameTestFiler(t, store)
	if err := store.InsertEntry(ctx, &filer.Entry{
		FullPath: util.FullPath(filePath),
		Attr: filer.Attr{
			Mtime:    time.Unix(1, 0),
			Crtime:   time.Unix(1, 0),
			FileSize: uint64(len(oldContent)),
		},
		Content: append([]byte(nil), oldContent...),
	}); err != nil {
		t.Fatalf("insert inline entry: %v", err)
	}
	fs := &FilerServer{filer: f, option: &FilerOption{SaveToFilerLimit: 8, MaxMB: 1}}
	r := httptest.NewRequest(http.MethodPut, filePath+"?op=append", strings.NewReader("new-"))
	chunks, _, _, err, smallContent := fs.uploadRequestToChunks(
		ctx, httptest.NewRecorder(), r, r.Body, 0, "append.txt", "", -1, &operation.StorageOption{},
	)
	if err == nil || !strings.Contains(err.Error(), "invalid chunk size 0") {
		t.Fatalf("promotion error = %v, want invalid chunk size", err)
	}
	if len(chunks) != 0 || smallContent != nil {
		t.Fatalf("invalid promotion returned data: chunks=%d inline=%q", len(chunks), smallContent)
	}
	unchanged, err := f.FindEntry(ctx, util.FullPath(filePath))
	if err != nil {
		t.Fatalf("find original entry: %v", err)
	}
	if !bytes.Equal(unchanged.Content, oldContent) {
		t.Fatalf("invalid promotion changed original content: %q", unchanged.Content)
	}
}

func TestFilerInlineAppendMultipartPostStaysInline(t *testing.T) {
	ctx := context.Background()
	const filePath = "/append.txt"
	oldContent := []byte("old-")
	appendContent := []byte("new-")
	store := newRenameTestStore()
	f := newRenameTestFiler(t, store)
	if err := store.InsertEntry(ctx, &filer.Entry{
		FullPath: util.FullPath(filePath),
		Attr: filer.Attr{
			Mtime:    time.Unix(1, 0),
			Crtime:   time.Unix(1, 0),
			FileSize: uint64(len(oldContent)),
		},
		Content: append([]byte(nil), oldContent...),
	}); err != nil {
		t.Fatalf("insert inline entry: %v", err)
	}
	fs := &FilerServer{filer: f, option: &FilerOption{SaveToFilerLimit: 12, MaxMB: 1}}

	var body bytes.Buffer
	multipartWriter := multipart.NewWriter(&body)
	part, err := multipartWriter.CreateFormFile("file", "append.txt")
	if err != nil {
		t.Fatalf("create multipart file part: %v", err)
	}
	if _, err = part.Write(appendContent); err != nil {
		t.Fatalf("write multipart file part: %v", err)
	}
	if err = multipartWriter.Close(); err != nil {
		t.Fatalf("close multipart body: %v", err)
	}
	r := httptest.NewRequest(http.MethodPost, "/?op=append", &body)
	r.Header.Set("Content-Type", multipartWriter.FormDataContentType())
	recorder := httptest.NewRecorder()
	result, requestMD5, err := fs.doPostAutoChunk(ctx, recorder, r, 4, int64(body.Len()), &operation.StorageOption{})
	if err != nil {
		t.Fatalf("POST inline append: %v", err)
	}
	if result == nil || result.Size != int64(len(oldContent)+len(appendContent)) {
		t.Fatalf("result = %#v, want size %d", result, len(oldContent)+len(appendContent))
	}
	wantMD5 := util.Md5(appendContent)
	if !bytes.Equal(requestMD5, wantMD5) {
		t.Fatalf("request MD5 = %x, want %x", requestMD5, wantMD5)
	}
	updated, err := f.FindEntry(ctx, util.FullPath(filePath))
	if err != nil {
		t.Fatalf("find updated entry: %v", err)
	}
	wantContent := append(append([]byte(nil), oldContent...), appendContent...)
	if !bytes.Equal(updated.Content, wantContent) || len(updated.Chunks) != 0 {
		t.Fatalf("multipart append result: content=%q chunks=%d, want inline %q", updated.Content, len(updated.Chunks), wantContent)
	}
}

// A browser sends the fields of a form in their order, which may put some ahead
// of the file. The content of a form without a file is its first field.
func TestFilerMultipartPostStoresTheFileAfterAField(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct{ name, target, path, file, want string }{
		{"field and file to a file path", "/a.txt", "/a.txt", "content", "content"},
		{"field and file to a folder", "/", "/upload.txt", "content", "content"},
		{"fields only", "/a.txt", "/a.txt", "", "public"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRenameTestFiler(t, newRenameTestStore())
			fs := &FilerServer{filer: f, option: &FilerOption{SaveToFilerLimit: 1024, MaxMB: 1}}
			var body bytes.Buffer
			form := multipart.NewWriter(&body)
			form.WriteField("visibility", "public")
			form.WriteField("album", "2026")
			if tc.file != "" {
				part, _ := form.CreateFormFile("file", "upload.txt")
				io.WriteString(part, tc.file)
			}
			form.Close()
			r := httptest.NewRequest(http.MethodPost, tc.target, &body)
			r.Header.Set("Content-Type", form.FormDataContentType())
			recorder := httptest.NewRecorder()
			fs.autoChunk(ctx, recorder, r, r.ContentLength, &operation.StorageOption{})
			if recorder.Code != http.StatusCreated {
				t.Fatalf("POST status = %d, body %s", recorder.Code, recorder.Body.String())
			}
			saved, err := f.FindEntry(ctx, util.FullPath(tc.path))
			if err != nil {
				t.Fatalf("find saved entry: %v", err)
			}
			if string(saved.Content) != tc.want {
				t.Errorf("stored %q, want %q", saved.Content, tc.want)
			}
		})
	}
}

func TestFilerSaveInsideMultipartPostRecordsSize(t *testing.T) {
	ctx := context.Background()
	content := []byte(`{"identities":[]}`)
	store := newRenameTestStore()
	f := newRenameTestFiler(t, store)
	fs := &FilerServer{filer: f, option: &FilerOption{MaxMB: 1}}

	var body bytes.Buffer
	multipartWriter := multipart.NewWriter(&body)
	part, err := multipartWriter.CreateFormFile("file", "identity.json")
	if err != nil {
		t.Fatalf("create multipart file part: %v", err)
	}
	if _, err = part.Write(content); err != nil {
		t.Fatalf("write multipart file part: %v", err)
	}
	if err = multipartWriter.Close(); err != nil {
		t.Fatalf("close multipart body: %v", err)
	}
	r := httptest.NewRequest(http.MethodPost, "/", &body)
	r.Header.Set("Content-Type", multipartWriter.FormDataContentType())
	result, requestMD5, err := fs.doPostAutoChunk(ctx, httptest.NewRecorder(), r, 4, int64(body.Len()), &operation.StorageOption{SaveInside: true})
	if err != nil {
		t.Fatalf("POST saveInside: %v", err)
	}
	if result == nil || result.Size != int64(len(content)) {
		t.Fatalf("result = %#v, want size %d", result, len(content))
	}
	wantMD5 := util.Md5(content)
	if !bytes.Equal(requestMD5, wantMD5) {
		t.Fatalf("request MD5 = %x, want %x", requestMD5, wantMD5)
	}
	saved, err := f.FindEntry(ctx, "/identity.json")
	if err != nil {
		t.Fatalf("find saved entry: %v", err)
	}
	if !bytes.Equal(saved.Content, content) || saved.FileSize != uint64(len(content)) {
		t.Fatalf("saved entry: content=%q size=%d, want %q size %d", saved.Content, saved.FileSize, content, len(content))
	}
	if !bytes.Equal(saved.Md5, wantMD5) {
		t.Fatalf("saved MD5 = %x, want %x", saved.Md5, wantMD5)
	}
}

func saveInsideMultipartRequest(t *testing.T, target, fileName string, content []byte) *http.Request {
	t.Helper()
	var body bytes.Buffer
	multipartWriter := multipart.NewWriter(&body)
	part, err := multipartWriter.CreateFormFile("file", fileName)
	if err != nil {
		t.Fatalf("create multipart file part: %v", err)
	}
	if _, err = part.Write(content); err != nil {
		t.Fatalf("write multipart file part: %v", err)
	}
	if err = multipartWriter.Close(); err != nil {
		t.Fatalf("close multipart body: %v", err)
	}
	r := httptest.NewRequest(http.MethodPost, target, &body)
	r.Header.Set("Content-Type", multipartWriter.FormDataContentType())
	return r
}

func TestFilerSaveInsideMultipartPostRejectsBadDigest(t *testing.T) {
	if fips140.Enforced() {
		t.Skip("GODEBUG=fips140=only refuses MD5")
	}
	ctx := context.Background()
	content := []byte(`{"identities":[]}`)
	store := newRenameTestStore()
	f := newRenameTestFiler(t, store)
	fs := &FilerServer{filer: f, option: &FilerOption{MaxMB: 1}}

	r := saveInsideMultipartRequest(t, "/", "identity.json", content)
	r.Header.Set("Content-Md5", util.Base64Encode([]byte("not the digest")))
	if _, _, err := fs.doPostAutoChunk(ctx, httptest.NewRecorder(), r, 4, r.ContentLength, &operation.StorageOption{SaveInside: true}); err == nil || !strings.Contains(err.Error(), "Content-Md5") {
		t.Fatalf("POST saveInside error = %v, want bad Content-MD5 error", err)
	}
	if _, err := f.FindEntry(ctx, "/identity.json"); !errors.Is(err, filer_pb.ErrNotFound) {
		t.Fatalf("bad digest still saved the entry: %v", err)
	}
}

func TestFilerSaveInsideMultipartAppendRejected(t *testing.T) {
	ctx := context.Background()
	const filePath = "/append-target.txt"
	appendContent := []byte("new")

	t.Run("chunk backed target", func(t *testing.T) {
		oldChunk := &filer_pb.FileChunk{FileId: "1,00000001", Offset: 0, Size: 4}
		store := newRenameTestStore()
		f := newRenameTestFiler(t, store)
		if err := store.InsertEntry(ctx, &filer.Entry{
			FullPath: util.FullPath(filePath),
			Attr: filer.Attr{
				Mtime:    time.Unix(1, 0),
				Crtime:   time.Unix(1, 0),
				FileSize: 4,
			},
			Chunks: []*filer_pb.FileChunk{oldChunk},
		}); err != nil {
			t.Fatalf("insert chunk-backed entry: %v", err)
		}

		fs := &FilerServer{filer: f, option: &FilerOption{MaxMB: 1}}
		r := saveInsideMultipartRequest(t, filePath+"?op=append", "append-target.txt", appendContent)
		if _, _, err := fs.doPostAutoChunk(ctx, httptest.NewRecorder(), r, 4, r.ContentLength, &operation.StorageOption{SaveInside: true}); err == nil {
			t.Fatal("saveInside append to chunk-backed entry succeeded")
		}
		recorder := httptest.NewRecorder()
		r = saveInsideMultipartRequest(t, filePath+"?op=append", "append-target.txt", appendContent)
		fs.autoChunk(ctx, recorder, r, r.ContentLength, &operation.StorageOption{SaveInside: true})
		if recorder.Code != http.StatusBadRequest {
			t.Fatalf("rejected saveInside append status = %d, want %d", recorder.Code, http.StatusBadRequest)
		}
		unchanged, err := f.FindEntry(ctx, util.FullPath(filePath))
		if err != nil {
			t.Fatalf("find entry after rejected append: %v", err)
		}
		if unchanged.FileSize != 4 || len(unchanged.Chunks) != 1 || len(unchanged.Content) != 0 {
			t.Fatalf("rejected append changed entry: size=%d chunks=%d content=%q", unchanged.FileSize, len(unchanged.Chunks), unchanged.Content)
		}
	})

	t.Run("inline target", func(t *testing.T) {
		oldContent := []byte("old-")
		store := newRenameTestStore()
		f := newRenameTestFiler(t, store)
		if err := store.InsertEntry(ctx, &filer.Entry{
			FullPath: util.FullPath(filePath),
			Attr: filer.Attr{
				Mtime:    time.Unix(1, 0),
				Crtime:   time.Unix(1, 0),
				FileSize: uint64(len(oldContent)),
			},
			Content: append([]byte(nil), oldContent...),
		}); err != nil {
			t.Fatalf("insert inline entry: %v", err)
		}

		fs := &FilerServer{filer: f, option: &FilerOption{MaxMB: 1}}
		r := saveInsideMultipartRequest(t, filePath+"?op=append", "append-target.txt", appendContent)
		if _, _, err := fs.doPostAutoChunk(ctx, httptest.NewRecorder(), r, 4, r.ContentLength, &operation.StorageOption{SaveInside: true}); err == nil {
			t.Fatal("saveInside append to inline entry succeeded")
		}
		recorder := httptest.NewRecorder()
		r = saveInsideMultipartRequest(t, filePath+"?op=append", "append-target.txt", appendContent)
		fs.autoChunk(ctx, recorder, r, r.ContentLength, &operation.StorageOption{SaveInside: true})
		if recorder.Code != http.StatusBadRequest {
			t.Fatalf("rejected saveInside append status = %d, want %d", recorder.Code, http.StatusBadRequest)
		}
		unchanged, err := f.FindEntry(ctx, util.FullPath(filePath))
		if err != nil {
			t.Fatalf("find entry after rejected append: %v", err)
		}
		if !bytes.Equal(unchanged.Content, oldContent) || unchanged.FileSize != uint64(len(oldContent)) {
			t.Fatalf("rejected append changed entry: content=%q size=%d", unchanged.Content, unchanged.FileSize)
		}
	})
}

func TestFilerInlineOffsetWriteRemainsUnsupported(t *testing.T) {
	ctx := context.Background()
	const filePath = "/offset.txt"
	oldContent := []byte("keep")
	store := newRenameTestStore()
	f := newRenameTestFiler(t, store)
	if err := store.InsertEntry(ctx, &filer.Entry{
		FullPath: util.FullPath(filePath),
		Attr: filer.Attr{
			Mtime:    time.Unix(1, 0),
			Crtime:   time.Unix(1, 0),
			FileSize: uint64(len(oldContent)),
		},
		Content: append([]byte(nil), oldContent...),
	}); err != nil {
		t.Fatalf("insert inline entry: %v", err)
	}

	fs := &FilerServer{filer: f, option: &FilerOption{SaveToFilerLimit: 12, MaxMB: 1}}
	r := httptest.NewRequest(http.MethodPut, filePath+"?offset=1", bytes.NewReader([]byte("X")))
	_, err, _ := fs.saveMetaData(ctx, r, "offset.txt", "", &operation.StorageOption{}, 4, nil, []*filer_pb.FileChunk{{Offset: 1, Size: 1}}, 2, nil)
	if err == nil || !strings.Contains(err.Error(), "offset write to inline small file is not supported") {
		t.Fatalf("offset write error = %v, want explicit unsupported error", err)
	}
	unchanged, err := f.FindEntry(ctx, util.FullPath(filePath))
	if err != nil {
		t.Fatalf("find original entry: %v", err)
	}
	if !bytes.Equal(unchanged.Content, oldContent) || unchanged.FileSize != uint64(len(oldContent)) {
		t.Fatalf("unsupported offset write changed entry: content=%q size=%d", unchanged.Content, unchanged.FileSize)
	}
}

func TestFilerPartialWriteRefusesRemoteOnlyEntry(t *testing.T) {
	ctx := context.Background()
	const filePath = "/remote.txt"
	for _, tc := range []struct {
		name    string
		query   string
		chunks  []*filer_pb.FileChunk
		content []byte
	}{
		{name: "chunk append", query: "?op=append", chunks: []*filer_pb.FileChunk{{FileId: "1,00000002", Size: 4}}},
		{name: "inline append", query: "?op=append", content: []byte("new-")},
		{name: "offset write", query: "?offset=2", chunks: []*filer_pb.FileChunk{{FileId: "1,00000002", Offset: 2, Size: 2}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newRenameTestStore()
			f := newRenameTestFiler(t, store)
			stored := &filer.Entry{
				FullPath: util.FullPath(filePath),
				Attr:     filer.Attr{Mtime: time.Unix(1, 0), Crtime: time.Unix(1, 0), Mode: 0644, FileSize: 4},
				Remote:   &filer_pb.RemoteEntry{StorageName: "remote", RemoteSize: 4, RemoteMtime: 1700000000},
			}
			if err := store.InsertEntry(ctx, stored); err != nil {
				t.Fatalf("insert remote-only entry: %v", err)
			}
			want := stored.ToProtoEntry()

			fs := &FilerServer{filer: f, option: &FilerOption{SaveToFilerLimit: 12, MaxMB: 1}}
			r := httptest.NewRequest(http.MethodPut, filePath+tc.query, bytes.NewReader([]byte("new-")))
			_, err, cleanupChunks := fs.saveMetaData(ctx, r, "remote.txt", "", &operation.StorageOption{}, 4, nil, tc.chunks, 4, tc.content)
			if err == nil || err.Error() != constants.ErrMsgPartialWriteRemoteOnly {
				t.Fatalf("partial write error = %v, want %q", err, constants.ErrMsgPartialWriteRemoteOnly)
			}
			if len(cleanupChunks) != len(tc.chunks) {
				t.Fatalf("refused write returned %d cleanup chunks, want %d", len(cleanupChunks), len(tc.chunks))
			}
			unchanged, err := f.FindEntry(ctx, util.FullPath(filePath))
			if err != nil {
				t.Fatalf("find remote-only entry: %v", err)
			}
			if !proto.Equal(unchanged.ToProtoEntry(), want) || !unchanged.IsInRemoteOnly() {
				t.Fatalf("refused write changed the remote-only entry: %v", unchanged.ToProtoEntry())
			}
		})
	}
}

// The data would be stored plain in an object that is read as encrypted.
func TestFilerPartialWriteRefusesEncryptedEntry(t *testing.T) {
	ctx := context.Background()
	const filePath = "/encrypted.txt"
	chunked := &filer.Entry{Chunks: []*filer_pb.FileChunk{{FileId: "1,00000001", Size: 4, SseType: filer_pb.SSEType_SSE_KMS}}}
	byKeyOnly := &filer.Entry{Chunks: []*filer_pb.FileChunk{{FileId: "1,00000001", Size: 4}}, Extended: map[string][]byte{
		s3_constants.SeaweedFSSSEIV:                           []byte("iv"),
		s3_constants.AmzServerSideEncryptionCustomerAlgorithm: []byte("AES256"),
	}}
	inline := &filer.Entry{Content: []byte("old-"), Extended: map[string][]byte{
		s3_constants.SeaweedFSSSES3Key:       []byte("key"),
		s3_constants.AmzServerSideEncryption: []byte("AES256"),
	}}
	appended := []*filer_pb.FileChunk{{FileId: "1,00000002", Size: 4}}
	for _, tc := range []struct {
		name    string
		stored  *filer.Entry
		query   string
		chunks  []*filer_pb.FileChunk
		content []byte
		size    int64
	}{
		{name: "append", stored: chunked, query: "?op=append", chunks: appended, size: 4},
		{name: "append, chunks without a type", stored: byKeyOnly, query: "?op=append", chunks: appended, size: 4},
		{name: "append to inline content", stored: inline, query: "?op=append", content: []byte("new-"), size: 4},
		{name: "offset write", stored: chunked, query: "?offset=2", chunks: []*filer_pb.FileChunk{{FileId: "1,00000002", Offset: 2, Size: 2}}, size: 4},
		{name: "empty append", stored: chunked, query: "?op=append"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newRenameTestStore()
			f := newRenameTestFiler(t, store)
			stored := tc.stored.ShallowClone()
			stored.FullPath = util.FullPath(filePath)
			stored.Attr = filer.Attr{Mtime: time.Unix(1, 0), Crtime: time.Unix(1, 0), Mode: 0644, FileSize: 4}
			if err := store.InsertEntry(ctx, stored); err != nil {
				t.Fatalf("insert encrypted entry: %v", err)
			}
			want := stored.ToProtoEntry()

			fs := &FilerServer{filer: f, option: &FilerOption{SaveToFilerLimit: 12, MaxMB: 1}}
			r := httptest.NewRequest(http.MethodPut, filePath+tc.query, nil)
			_, err, cleanupChunks := fs.saveMetaData(ctx, r, "encrypted.txt", "", &operation.StorageOption{}, 4, nil, tc.chunks, tc.size, tc.content)
			if tc.size == 0 {
				if err != nil {
					t.Fatalf("an empty append stores no data, got %v", err)
				}
				return
			}
			if err == nil || err.Error() != constants.ErrMsgPartialWriteEncrypted {
				t.Fatalf("partial write error = %v, want %q", err, constants.ErrMsgPartialWriteEncrypted)
			}
			if len(cleanupChunks) != len(tc.chunks) {
				t.Fatalf("refused write returned %d cleanup chunks, want %d", len(cleanupChunks), len(tc.chunks))
			}
			unchanged, err := f.FindEntry(ctx, util.FullPath(filePath))
			if err != nil {
				t.Fatalf("find encrypted entry: %v", err)
			}
			if !proto.Equal(unchanged.ToProtoEntry(), want) {
				t.Fatalf("refused write changed the encrypted entry: %v", unchanged.ToProtoEntry())
			}
		})
	}
}

func TestFilerInlineAppendReadErrorKeepsOriginalEntry(t *testing.T) {
	ctx := context.Background()
	const filePath = "/append.txt"
	oldContent := []byte("old-")
	store := newRenameTestStore()
	f := newRenameTestFiler(t, store)
	if err := store.InsertEntry(ctx, &filer.Entry{
		FullPath: util.FullPath(filePath),
		Attr: filer.Attr{
			Mtime:    time.Unix(1, 0),
			Crtime:   time.Unix(1, 0),
			FileSize: uint64(len(oldContent)),
		},
		Content: append([]byte(nil), oldContent...),
	}); err != nil {
		t.Fatalf("insert inline entry: %v", err)
	}
	fs := &FilerServer{filer: f, option: &FilerOption{SaveToFilerLimit: 12, MaxMB: 1}}
	r := httptest.NewRequest(http.MethodPut, filePath+"?op=append", nil)
	fileChunks, _, _, err, smallContent := fs.uploadRequestToChunks(
		ctx, httptest.NewRecorder(), r, &inlineAppendReadError{}, 4, "append.txt", "", -1, &operation.StorageOption{},
	)
	if err == nil || !strings.Contains(err.Error(), "read input: injected read failure") {
		t.Fatalf("read error = %v, want propagated input read failure", err)
	}
	if len(fileChunks) != 0 || smallContent != nil {
		t.Fatalf("failed read produced chunks/content: chunks=%d content=%q", len(fileChunks), smallContent)
	}
	unchanged, err := f.FindEntry(ctx, util.FullPath(filePath))
	if err != nil {
		t.Fatalf("find original entry: %v", err)
	}
	if !bytes.Equal(unchanged.Content, oldContent) {
		t.Fatalf("failed read changed original content: %q", unchanged.Content)
	}
}

type inlineAppendReadError struct {
	readData bool
}

func (r *inlineAppendReadError) Read(p []byte) (int, error) {
	if r.readData {
		return 0, errors.New("injected read failure")
	}
	r.readData = true
	return copy(p, []byte("new-")), nil
}

func TestFilerInlineAppendBadDigestKeepsOriginalEntry(t *testing.T) {
	if fips140.Enforced() {
		t.Skip("GODEBUG=fips140=only refuses MD5")
	}
	ctx := context.Background()
	const filePath = "/append.txt"
	oldContent := []byte("old-")
	store := newRenameTestStore()
	f := newRenameTestFiler(t, store)
	if err := store.InsertEntry(ctx, &filer.Entry{
		FullPath: util.FullPath(filePath),
		Attr: filer.Attr{
			Mtime:    time.Unix(1, 0),
			Crtime:   time.Unix(1, 0),
			FileSize: uint64(len(oldContent)),
		},
		Content: append([]byte(nil), oldContent...),
	}); err != nil {
		t.Fatalf("insert inline entry: %v", err)
	}
	fs := &FilerServer{filer: f, option: &FilerOption{SaveToFilerLimit: 12, MaxMB: 1}}
	r := httptest.NewRequest(http.MethodPut, filePath+"?op=append", strings.NewReader("new-"))
	r.Header.Set("Content-MD5", "not-the-correct-digest")
	_, _, err := fs.doPutAutoChunk(ctx, httptest.NewRecorder(), r, 4, 4, &operation.StorageOption{})
	if err == nil || !strings.Contains(err.Error(), "Content-Md5") {
		t.Fatalf("PUT error = %v, want bad Content-MD5 error", err)
	}
	unchanged, err := f.FindEntry(ctx, util.FullPath(filePath))
	if err != nil {
		t.Fatalf("find original entry: %v", err)
	}
	if !bytes.Equal(unchanged.Content, oldContent) || len(unchanged.Chunks) != 0 {
		t.Fatalf("bad digest changed original entry: content=%q chunks=%d", unchanged.Content, len(unchanged.Chunks))
	}
}

func TestFilerChunkAppendStillOffsetsNewChunks(t *testing.T) {
	ctx := context.Background()
	const filePath = "/chunked.txt"
	oldChunk := &filer_pb.FileChunk{FileId: "1,00000001", Offset: 0, Size: 4}
	newChunk := &filer_pb.FileChunk{FileId: "1,00000002", Offset: 0, Size: 3}
	store := newRenameTestStore()
	f := newRenameTestFiler(t, store)
	if err := store.InsertEntry(ctx, &filer.Entry{
		FullPath: util.FullPath(filePath),
		Attr: filer.Attr{
			Mtime:    time.Unix(1, 0),
			Crtime:   time.Unix(1, 0),
			FileSize: 4,
		},
		Chunks: []*filer_pb.FileChunk{oldChunk},
	}); err != nil {
		t.Fatalf("insert chunk-backed entry: %v", err)
	}

	fs := &FilerServer{filer: f, option: &FilerOption{SaveToFilerLimit: 12, MaxMB: 1}}
	r := httptest.NewRequest(http.MethodPut, filePath+"?op=append", strings.NewReader("new"))
	result, err, cleanupChunks := fs.saveMetaData(ctx, r, "chunked.txt", "", &operation.StorageOption{}, 4, nil, []*filer_pb.FileChunk{newChunk}, 3, nil)
	if err != nil {
		t.Fatalf("append to chunk-backed entry: %v", err)
	}
	if len(cleanupChunks) != 0 {
		t.Fatalf("successful chunk append returned cleanup chunks: %#v", cleanupChunks)
	}
	updated, err := f.FindEntry(ctx, util.FullPath(filePath))
	if err != nil {
		t.Fatalf("find updated entry: %v", err)
	}
	if result == nil || result.Size != 7 || updated.FileSize != 7 || len(updated.Chunks) != 2 {
		t.Fatalf("append result=%#v entry-size=%d chunks=%d, want size 7 and two chunks", result, updated.FileSize, len(updated.Chunks))
	}
	if updated.Chunks[0].Offset != 0 || updated.Chunks[0].GetFileIdString() != oldChunk.GetFileIdString() || updated.Chunks[1].Offset != 4 || updated.Chunks[1].GetFileIdString() != newChunk.GetFileIdString() {
		t.Fatalf("chunk append metadata = %#v, want offsets 0 and 4 with old and new file IDs", updated.Chunks)
	}
}

func TestFilerChunkAppendEmptyKeepsContentDigests(t *testing.T) {
	ctx := context.Background()
	const filePath = "/chunked.txt"
	md5 := util.Md5([]byte("old-"))
	store := newRenameTestStore()
	f := newRenameTestFiler(t, store)
	if err := store.InsertEntry(ctx, &filer.Entry{
		FullPath: util.FullPath(filePath),
		Attr: filer.Attr{
			Mtime:    time.Unix(1, 0),
			Crtime:   time.Unix(1, 0),
			FileSize: 4,
			Md5:      md5,
		},
		Chunks:   []*filer_pb.FileChunk{{FileId: "1,00000001", Offset: 0, Size: 4}},
		Extended: contentDigestKeys(),
	}); err != nil {
		t.Fatalf("insert chunk-backed entry: %v", err)
	}

	fs := &FilerServer{filer: f, option: &FilerOption{SaveToFilerLimit: 12, MaxMB: 1}}
	r := httptest.NewRequest(http.MethodPut, filePath+"?op=append", bytes.NewReader(nil))
	if _, err, _ := fs.saveMetaData(ctx, r, "chunked.txt", "", &operation.StorageOption{}, 4, nil, nil, 0, nil); err != nil {
		t.Fatalf("empty append to chunk-backed entry: %v", err)
	}
	updated, err := f.FindEntry(ctx, util.FullPath(filePath))
	if err != nil {
		t.Fatalf("find updated entry: %v", err)
	}
	if !bytes.Equal(updated.Md5, md5) {
		t.Fatalf("empty append dropped the MD5: %x", updated.Md5)
	}
	requireContentDigestKeys(t, updated)
}

func TestFilerEmptyOffsetWriteKeepsTheFile(t *testing.T) {
	ctx := context.Background()
	const filePath = "/file.txt"
	// so many small chunks that a write would merge them
	var chunks []*filer_pb.FileChunk
	for i := 0; i < 300; i++ {
		chunks = append(chunks, &filer_pb.FileChunk{FileId: fmt.Sprintf("1,%08x", i+1), Offset: int64(i) * 4, Size: 4})
	}
	for name, stored := range map[string]*filer.Entry{
		"chunks": {Attr: filer.Attr{FileSize: 1200, Md5: util.Md5([]byte("old-"))}, Chunks: chunks},
		"inline": {Attr: filer.Attr{FileSize: 4, Md5: util.Md5([]byte("old-"))}, Content: []byte("old-")},
	} {
		t.Run(name, func(t *testing.T) {
			stored.FullPath = util.FullPath(filePath)
			stored.Mtime, stored.Crtime = time.Unix(1, 0), time.Unix(1, 0)
			stored.Extended = contentDigestKeys()
			store := newRenameTestStore()
			f := newRenameTestFiler(t, store)
			if err := store.InsertEntry(ctx, stored); err != nil {
				t.Fatalf("insert entry: %v", err)
			}
			before, err := f.FindEntry(ctx, util.FullPath(filePath))
			if err != nil {
				t.Fatalf("find stored entry: %v", err)
			}
			want := proto.Clone(before.ToProtoEntry()).(*filer_pb.Entry)

			fs := &FilerServer{filer: f, option: &FilerOption{MaxMB: 1}}
			r := httptest.NewRequest(http.MethodPut, filePath+"?offset=2", bytes.NewReader(nil))
			recorder := httptest.NewRecorder()
			fs.autoChunk(ctx, recorder, r, 0, &operation.StorageOption{})
			if recorder.Code != http.StatusCreated {
				t.Fatalf("PUT status = %d, body %s", recorder.Code, recorder.Body.String())
			}
			after, err := f.FindEntry(ctx, util.FullPath(filePath))
			if err != nil {
				t.Fatalf("find entry: %v", err)
			}
			if got := after.ToProtoEntry(); !proto.Equal(got, want) {
				t.Fatalf("an empty write changed the file to %v, want %v", got, want)
			}
		})
	}
}

func TestFilerInlineAppendPromotesAtLimit(t *testing.T) {
	for _, tc := range []struct {
		name          string
		appendContent string
		failStore     bool
		failVerify    bool
	}{
		{name: "exactly reaches limit", appendContent: "new-"},
		{name: "crosses limit", appendContent: "new!!"},
		{name: "metadata write fails", appendContent: "new-", failStore: true},
		{name: "metadata result cannot be verified", appendContent: "new-", failStore: true, failVerify: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			const (
				filePath = "/append.txt"
				limit    = int64(8)
			)
			oldContent := []byte("old-")
			appendContent := []byte(tc.appendContent)
			store := newRenameTestStore()
			f := newRenameTestFiler(t, store)
			if err := store.InsertEntry(ctx, &filer.Entry{
				FullPath: util.FullPath(filePath),
				Attr: filer.Attr{
					Mtime:    time.Unix(1, 0),
					Crtime:   time.Unix(1, 0),
					Mode:     0640,
					FileSize: uint64(len(oldContent)),
				},
				Content: append([]byte(nil), oldContent...),
			}); err != nil {
				t.Fatalf("insert inline entry: %v", err)
			}

			fs, uploadedChunks := newInlineAppendUploadServer(t, f, limit, 4)
			r := httptest.NewRequest(http.MethodPut, filePath+"?op=append", bytes.NewReader(appendContent))
			r.ContentLength = -1
			fileChunks, md5Hash, chunkOffset, err, smallContent := fs.uploadRequestToChunks(
				ctx, httptest.NewRecorder(), r, r.Body, 4, "append.txt", "", -1, &operation.StorageOption{},
			)
			if err != nil {
				t.Fatalf("prepare append: %v", err)
			}
			if len(fileChunks) == 0 {
				t.Fatal("append reaching the inline limit was not uploaded as chunks")
			}
			if smallContent != nil {
				t.Fatalf("append reaching the inline limit was buffered as inline content: %q", smallContent)
			}
			if chunkOffset != int64(len(appendContent)) {
				t.Fatalf("append size = %d, want %d", chunkOffset, len(appendContent))
			}
			wantAppendMD5 := util.Md5(appendContent)
			if got := md5Hash.Sum(nil); !bytes.Equal(got, wantAppendMD5) {
				t.Fatalf("append MD5 = %x, want %x", got, wantAppendMD5)
			}

			if tc.failVerify {
				f.Store = filer.NewFilerStoreWrapper(&inlineAppendUncertainUpdateStore{
					renameTestStore: store,
					err:             errors.New("injected ambiguous metadata update failure"),
				})
			} else if tc.failStore {
				f.Store = filer.NewFilerStoreWrapper(&inlineAppendFailUpdateStore{
					renameTestStore: store,
					err:             errors.New("injected metadata update failure"),
				})
			}

			result, err, cleanupChunks := fs.saveMetaData(ctx, r, "append.txt", "", &operation.StorageOption{}, 4, md5Hash.Sum(nil), fileChunks, chunkOffset, smallContent)
			if tc.failStore {
				if err == nil {
					t.Fatal("save appended entry succeeded despite injected metadata failure")
				}
				if tc.failVerify {
					if len(cleanupChunks) != 0 {
						t.Fatalf("unverified metadata state returned %d chunks for deletion, want retain all", len(cleanupChunks))
					}
				} else if len(cleanupChunks) != len(fileChunks)+1 {
					t.Fatalf("cleanup chunk count = %d, want uploaded append chunks %d plus one converted prefix chunk", len(cleanupChunks), len(fileChunks))
				}
				for _, chunk := range cleanupChunks {
					if _, found := uploadedChunks.get(chunk.GetFileIdString()); !found {
						t.Fatalf("cleanup includes chunk %s without uploaded data", chunk.GetFileIdString())
					}
				}
				unchanged, findErr := store.FindEntry(ctx, util.FullPath(filePath))
				if findErr != nil {
					t.Fatalf("find original entry after failed update: %v", findErr)
				}
				if !bytes.Equal(unchanged.Content, oldContent) || len(unchanged.Chunks) != 0 {
					t.Fatalf("failed update changed original entry: content=%q chunks=%d", unchanged.Content, len(unchanged.Chunks))
				}
				return
			}
			if err != nil {
				t.Fatalf("save appended entry: %v", err)
			}
			if len(cleanupChunks) != 0 {
				t.Fatalf("successful append returned uncommitted chunks: %#v", cleanupChunks)
			}

			updated, err := f.FindEntry(ctx, util.FullPath(filePath))
			if err != nil {
				t.Fatalf("find updated entry: %v", err)
			}
			if len(updated.Content) != 0 {
				t.Fatalf("promoted entry still has inline content %q", updated.Content)
			}
			if len(updated.Chunks) == 0 {
				t.Fatal("promoted entry has no chunks")
			}
			wantContent := append(append([]byte(nil), oldContent...), appendContent...)
			if result == nil || result.Size != int64(len(wantContent)) {
				t.Fatalf("result = %#v, want size %d", result, len(wantContent))
			}
			if updated.FileSize != uint64(len(wantContent)) {
				t.Fatalf("file size = %d, want %d", updated.FileSize, len(wantContent))
			}

			sort.Slice(updated.Chunks, func(i, j int) bool {
				return updated.Chunks[i].Offset < updated.Chunks[j].Offset
			})
			var gotContent []byte
			for _, chunk := range updated.Chunks {
				if chunk.Offset != int64(len(gotContent)) {
					t.Fatalf("chunk %s starts at %d, want contiguous offset %d", chunk.FileId, chunk.Offset, len(gotContent))
				}
				data, found := uploadedChunks.get(chunk.GetFileIdString())
				if !found {
					t.Fatalf("no uploaded data for chunk %s", chunk.GetFileIdString())
				}
				if uint64(len(data)) != chunk.Size {
					t.Fatalf("chunk %s metadata size = %d, uploaded size = %d", chunk.FileId, chunk.Size, len(data))
				}
				gotContent = append(gotContent, data...)
			}
			if !bytes.Equal(gotContent, wantContent) {
				t.Fatalf("chunk data = %q, want %q", gotContent, wantContent)
			}
		})
	}
}

func TestFilerInlineAppendRealThresholdBoundaries(t *testing.T) {
	const (
		filePath = "/append-boundary.bin"
		limit    = 65536
		oldSize  = 4096
	)
	for _, finalSize := range []int{limit - 1, limit, limit + 1} {
		t.Run(fmt.Sprintf("final_size_%d", finalSize), func(t *testing.T) {
			ctx := context.Background()
			oldContent := inlineAppendTestBytes(oldSize, 1)
			appendContent := inlineAppendTestBytes(finalSize-oldSize, 2)
			store := newRenameTestStore()
			f := newRenameTestFiler(t, store)
			if err := store.InsertEntry(ctx, &filer.Entry{
				FullPath: util.FullPath(filePath),
				Attr: filer.Attr{
					Mtime:    time.Unix(1, 0),
					Crtime:   time.Unix(1, 0),
					FileSize: uint64(len(oldContent)),
				},
				Content: oldContent,
			}); err != nil {
				t.Fatalf("insert inline entry: %v", err)
			}

			fs, uploaded := newInlineAppendUploadServer(t, f, limit, 1)
			r := httptest.NewRequest(http.MethodPut, filePath+"?op=append", bytes.NewReader(appendContent))
			r.ContentLength = -1
			fileChunks, md5Hash, chunkOffset, err, smallContent := fs.uploadRequestToChunks(
				ctx, httptest.NewRecorder(), r, r.Body, limit, "append-boundary.bin", "", -1, &operation.StorageOption{},
			)
			if err != nil {
				t.Fatalf("prepare append: %v", err)
			}
			if md5Hash == nil || chunkOffset != int64(len(appendContent)) {
				t.Fatalf("append digest/size = %v/%d, want non-nil digest and %d", md5Hash, chunkOffset, len(appendContent))
			}

			result, saveErr, cleanupChunks := fs.saveMetaData(ctx, r, "append-boundary.bin", "", &operation.StorageOption{}, limit, md5Hash.Sum(nil), fileChunks, chunkOffset, smallContent)
			if saveErr != nil {
				t.Fatalf("save appended entry: %v", saveErr)
			}
			if len(cleanupChunks) != 0 {
				t.Fatalf("successful append returned cleanup chunks: %#v", cleanupChunks)
			}
			updated, err := f.FindEntry(ctx, util.FullPath(filePath))
			if err != nil {
				t.Fatalf("find updated entry: %v", err)
			}
			if result == nil || result.Size != int64(finalSize) || updated.FileSize != uint64(finalSize) {
				t.Fatalf("result=%#v entry size=%d, want %d", result, updated.FileSize, finalSize)
			}

			wantContent := append(append([]byte(nil), oldContent...), appendContent...)
			if finalSize < limit {
				if len(fileChunks) != 0 || smallContent == nil || uploaded.count() != 0 {
					t.Fatalf("below-limit path uploaded data: chunks=%d inline=%d volume uploads=%d", len(fileChunks), len(smallContent), uploaded.count())
				}
				if !bytes.Equal(updated.Content, wantContent) || len(updated.Chunks) != 0 {
					t.Fatalf("below-limit entry: content size=%d chunks=%d", len(updated.Content), len(updated.Chunks))
				}
				return
			}

			if smallContent != nil || len(updated.Content) != 0 || len(updated.Chunks) == 0 {
				t.Fatalf("at/above-limit entry: inline=%d chunks=%d", len(updated.Content), len(updated.Chunks))
			}
			sort.Slice(updated.Chunks, func(i, j int) bool {
				return updated.Chunks[i].Offset < updated.Chunks[j].Offset
			})
			var reconstructed []byte
			for _, chunk := range updated.Chunks {
				if chunk.Offset != int64(len(reconstructed)) {
					t.Fatalf("chunk offset = %d, want %d", chunk.Offset, len(reconstructed))
				}
				data, found := uploaded.get(chunk.GetFileIdString())
				if !found {
					t.Fatalf("missing Volume data for %s", chunk.GetFileIdString())
				}
				if chunk.IsCompressed {
					data, err = util.DecompressData(data)
					if err != nil {
						t.Fatalf("decompress uploaded chunk %s: %v", chunk.GetFileIdString(), err)
					}
				}
				if uint64(len(data)) != chunk.Size {
					t.Fatalf("chunk size = %d, want %d", len(data), chunk.Size)
				}
				reconstructed = append(reconstructed, data...)
			}
			if !bytes.Equal(reconstructed, wantContent) {
				t.Fatalf("reconstructed %d bytes, want %d", len(reconstructed), len(wantContent))
			}
		})
	}
}

func TestFilerInlineAppendEmptyFileStaysInline(t *testing.T) {
	ctx := context.Background()
	const filePath = "/append.txt"
	appendContent := []byte("new-")
	store := newRenameTestStore()
	f := newRenameTestFiler(t, store)
	if err := store.InsertEntry(ctx, &filer.Entry{
		FullPath: util.FullPath(filePath),
		Attr: filer.Attr{
			Mtime:  time.Unix(1, 0),
			Crtime: time.Unix(1, 0),
		},
	}); err != nil {
		t.Fatalf("insert empty entry: %v", err)
	}

	fs := &FilerServer{filer: f, option: &FilerOption{SaveToFilerLimit: 12, MaxMB: 1}}
	r := httptest.NewRequest(http.MethodPut, filePath+"?op=append", bytes.NewReader(appendContent))
	r.ContentLength = -1
	fileChunks, md5Hash, chunkOffset, err, smallContent := fs.uploadRequestToChunks(
		ctx, httptest.NewRecorder(), r, r.Body, 4, "append.txt", "", -1, &operation.StorageOption{},
	)
	if err != nil {
		t.Fatalf("prepare append to empty file: %v", err)
	}
	if len(fileChunks) != 0 || !bytes.Equal(smallContent, appendContent) {
		t.Fatalf("append to empty file uploaded instead of inline: chunks=%d inline=%q", len(fileChunks), smallContent)
	}

	result, err, cleanupChunks := fs.saveMetaData(ctx, r, "append.txt", "", &operation.StorageOption{}, 4, md5Hash.Sum(nil), fileChunks, chunkOffset, smallContent)
	if err != nil {
		t.Fatalf("save append to empty file: %v", err)
	}
	if len(cleanupChunks) != 0 || result == nil || result.Size != int64(len(appendContent)) {
		t.Fatalf("append result=%#v cleanup=%d", result, len(cleanupChunks))
	}
	updated, err := f.FindEntry(ctx, util.FullPath(filePath))
	if err != nil {
		t.Fatalf("find updated entry: %v", err)
	}
	if !bytes.Equal(updated.Content, appendContent) || len(updated.Chunks) != 0 || updated.FileSize != uint64(len(appendContent)) {
		t.Fatalf("append to empty file: content=%q chunks=%d size=%d", updated.Content, len(updated.Chunks), updated.FileSize)
	}
}

func TestFilerInlineAppendKeepsETag(t *testing.T) {
	ctx := context.Background()
	const filePath = "/append.txt"
	oldContent := []byte("old-")
	appendContent := []byte("new-")
	store := newRenameTestStore()
	f := newRenameTestFiler(t, store)
	if err := store.InsertEntry(ctx, &filer.Entry{
		FullPath: util.FullPath(filePath),
		Attr: filer.Attr{
			Mtime:    time.Unix(1, 0),
			Crtime:   time.Unix(1, 0),
			FileSize: uint64(len(oldContent)),
		},
		Content: append([]byte(nil), oldContent...),
	}); err != nil {
		t.Fatalf("insert inline entry: %v", err)
	}

	fs := &FilerServer{filer: f, option: &FilerOption{SaveToFilerLimit: 12, MaxMB: 1}}
	r := httptest.NewRequest(http.MethodPut, filePath+"?op=append", bytes.NewReader(appendContent))
	r.ContentLength = -1
	if _, err, cleanupChunks := fs.saveMetaData(ctx, r, "append.txt", "", &operation.StorageOption{}, 4, nil, nil, int64(len(appendContent)), appendContent); err != nil {
		t.Fatalf("save inline append: %v", err)
	} else if len(cleanupChunks) != 0 {
		t.Fatalf("inline append returned cleanup chunks: %#v", cleanupChunks)
	}
	updated, err := f.FindEntry(ctx, util.FullPath(filePath))
	if err != nil {
		t.Fatalf("find updated entry: %v", err)
	}
	wantContent := append(append([]byte(nil), oldContent...), appendContent...)
	wantMD5 := util.Md5(wantContent)
	if !bytes.Equal(updated.Md5, wantMD5) {
		t.Fatalf("entry MD5 = %x, want %x", updated.Md5, wantMD5)
	}
	if got, want := filer.ETagEntry(updated), fmt.Sprintf("%x", wantMD5); got != want {
		t.Fatalf("entry ETag = %q, want %q", got, want)
	}
}

func TestFilerInlineAppendConcurrentKeepsAllData(t *testing.T) {
	ctx := context.Background()
	const filePath = "/append.txt"
	oldContent := []byte("old-")
	store := newRenameTestStore()
	f := newRenameTestFiler(t, store)
	f.Store = filer.NewFilerStoreWrapper(&inlineAppendSlowFindStore{renameTestStore: store, delay: 2 * time.Millisecond})
	if err := store.InsertEntry(ctx, &filer.Entry{
		FullPath: util.FullPath(filePath),
		Attr: filer.Attr{
			Mtime:    time.Unix(1, 0),
			Crtime:   time.Unix(1, 0),
			FileSize: uint64(len(oldContent)),
		},
		Content: append([]byte(nil), oldContent...),
	}); err != nil {
		t.Fatalf("insert inline entry: %v", err)
	}

	fs := &FilerServer{
		filer:          f,
		option:         &FilerOption{SaveToFilerLimit: 64, MaxMB: 1},
		entryLockTable: util.NewLockTable[util.FullPath](),
	}
	markers := []string{"A1", "B2", "C3", "D4", "E5", "F6", "G7", "H8"}
	var wg sync.WaitGroup
	errs := make(chan error, len(markers))
	for _, marker := range markers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := httptest.NewRequest(http.MethodPut, filePath+"?op=append", strings.NewReader(marker))
			_, err, _ := fs.saveMetaData(ctx, r, "append.txt", "", &operation.StorageOption{}, 4, nil, nil, int64(len(marker)), []byte(marker))
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent append failed: %v", err)
		}
	}

	updated, err := f.FindEntry(ctx, util.FullPath(filePath))
	if err != nil {
		t.Fatalf("find updated entry: %v", err)
	}
	if len(updated.Chunks) != 0 {
		t.Fatalf("concurrent appends promoted the entry to %d chunks", len(updated.Chunks))
	}
	got := string(updated.Content)
	if !strings.HasPrefix(got, string(oldContent)) {
		t.Fatalf("concurrent append content = %q, want prefix %q", got, oldContent)
	}
	for _, marker := range markers {
		if !strings.Contains(got, marker) {
			t.Fatalf("concurrent append lost marker %q: content = %q", marker, got)
		}
	}
	if updated.FileSize != uint64(len(oldContent)+len(markers)*2) {
		t.Fatalf("final size = %d, want %d", updated.FileSize, len(oldContent)+len(markers)*2)
	}
}

func TestFilerConcurrentOverwritesQueueReplacedChunks(t *testing.T) {
	ctx := context.Background()
	const filePath = "/overwrite.txt"
	store := newRenameTestStore()
	f := newRenameTestFiler(t, store)
	f.Store = filer.NewFilerStoreWrapper(&inlineAppendSlowFindStore{renameTestStore: store, delay: 2 * time.Millisecond})
	written := []string{"1,00000001"}
	if err := store.InsertEntry(ctx, &filer.Entry{
		FullPath: util.FullPath(filePath),
		Attr:     filer.Attr{Mtime: time.Unix(1, 0), Crtime: time.Unix(1, 0), FileSize: 4},
		Chunks:   []*filer_pb.FileChunk{{FileId: written[0], Size: 4}},
	}); err != nil {
		t.Fatalf("insert chunk-backed entry: %v", err)
	}

	fs := &FilerServer{
		filer:          f,
		option:         &FilerOption{MaxMB: 1},
		entryLockTable: util.NewLockTable[util.FullPath](),
	}
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := 2; i < 10; i++ {
		fileId := fmt.Sprintf("1,%08x", i)
		written = append(written, fileId)
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := httptest.NewRequest(http.MethodPut, filePath, strings.NewReader("data"))
			_, err, _ := fs.saveMetaData(ctx, r, "overwrite.txt", "", &operation.StorageOption{}, 4, nil, []*filer_pb.FileChunk{{FileId: fileId, Size: 4}}, 4, nil)
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent overwrite failed: %v", err)
		}
	}

	final, err := f.FindEntry(ctx, util.FullPath(filePath))
	if err != nil {
		t.Fatalf("find overwritten entry: %v", err)
	}
	if len(final.Chunks) != 1 {
		t.Fatalf("final entry has %d chunks, want 1", len(final.Chunks))
	}
	queued := make(map[string]bool)
	for i := 0; i < 2; i++ {
		f.FileIdDeletionQueue.Consume(func(fileIds []string) {
			for _, fileId := range fileIds {
				queued[fileId] = true
			}
		})
	}
	live := final.Chunks[0].GetFileIdString()
	for _, fileId := range written {
		if fileId == live {
			if queued[fileId] {
				t.Errorf("live chunk %s was queued for deletion", fileId)
			}
		} else if !queued[fileId] {
			t.Errorf("chunk %s is neither referenced by the entry nor queued for deletion", fileId)
		}
	}
}

type inlineAppendSlowFindStore struct {
	*renameTestStore
	delay time.Duration
}

func (s *inlineAppendSlowFindStore) FindEntry(ctx context.Context, path util.FullPath) (*filer.Entry, error) {
	time.Sleep(s.delay)
	return s.renameTestStore.FindEntry(ctx, path)
}

type inlineAppendFailUpdateStore struct {
	*renameTestStore
	err error
}

func (s *inlineAppendFailUpdateStore) UpdateEntry(context.Context, *filer.Entry) error {
	return s.err
}

type inlineAppendUncertainUpdateStore struct {
	*renameTestStore
	err          error
	updateFailed atomic.Bool
}

func (s *inlineAppendUncertainUpdateStore) UpdateEntry(context.Context, *filer.Entry) error {
	s.updateFailed.Store(true)
	return s.err
}

func (s *inlineAppendUncertainUpdateStore) FindEntry(ctx context.Context, path util.FullPath) (*filer.Entry, error) {
	if s.updateFailed.Load() {
		return nil, errors.New("injected verification lookup failure")
	}
	return s.renameTestStore.FindEntry(ctx, path)
}

type inlineAppendVolumeData struct {
	mu     sync.Mutex
	data   map[string][]byte
	taken  string // the file id another needle has
	gzip   map[string]bool
	master *inlineAppendFakeMaster
}

func (d *inlineAppendVolumeData) take(fileID string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.taken = fileID
}

func (d *inlineAppendVolumeData) get(fileID string) ([]byte, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	data, ok := d.data[fileID]
	return append([]byte(nil), data...), ok
}

func (d *inlineAppendVolumeData) count() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.data)
}

func inlineAppendTestBytes(length int, seed int64) []byte {
	data := make([]byte, length)
	_, _ = rand.New(rand.NewSource(seed)).Read(data)
	return data
}

type inlineAppendFakeMaster struct {
	master_pb.UnimplementedSeaweedServer
	volumeHost string
	nextFileID atomic.Uint32
	keyed      atomic.Bool // assign file ids with a needle key, so that they parse
}

func (m *inlineAppendFakeMaster) KeepConnected(stream grpc.BidiStreamingServer[master_pb.KeepConnectedRequest, master_pb.KeepConnectedResponse]) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	if err := stream.Send(&master_pb.KeepConnectedResponse{}); err != nil {
		return err
	}
	<-stream.Context().Done()
	return stream.Context().Err()
}

func (m *inlineAppendFakeMaster) Assign(_ context.Context, _ *master_pb.AssignRequest) (*master_pb.AssignResponse, error) {
	n := m.nextFileID.Add(1)
	fid := fmt.Sprintf("1,%08x", n)
	if m.keyed.Load() {
		fid = fmt.Sprintf("1,01%08x", n)
	}
	return &master_pb.AssignResponse{
		Fid:   fid,
		Count: 1,
		Location: &master_pb.Location{
			Url:       m.volumeHost,
			PublicUrl: m.volumeHost,
		},
	}, nil
}

func (m *inlineAppendFakeMaster) LookupVolume(_ context.Context, req *master_pb.LookupVolumeRequest) (*master_pb.LookupVolumeResponse, error) {
	resp := &master_pb.LookupVolumeResponse{}
	for _, id := range req.VolumeOrFileIds {
		resp.VolumeIdLocations = append(resp.VolumeIdLocations, &master_pb.LookupVolumeResponse_VolumeIdLocation{
			VolumeOrFileId: id,
			Locations:      []*master_pb.Location{{Url: m.volumeHost, PublicUrl: m.volumeHost}},
		})
	}
	return resp, nil
}

func newInlineAppendUploadServer(t *testing.T, f *filer.Filer, saveToFilerLimit int64, maxMB int) (*FilerServer, *inlineAppendVolumeData) {
	t.Helper()

	uploaded := &inlineAppendVolumeData{data: make(map[string][]byte), gzip: make(map[string]bool)}
	volumeServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet || r.Method == http.MethodHead {
			data, ok := uploaded.get(strings.TrimPrefix(r.URL.Path, "/"))
			if !ok {
				http.NotFound(w, r)
				return
			}
			uploaded.mu.Lock()
			if uploaded.gzip[strings.TrimPrefix(r.URL.Path, "/")] {
				w.Header().Set("Content-Encoding", "gzip")
			}
			uploaded.mu.Unlock()
			http.ServeContent(w, r, "chunk", time.Time{}, bytes.NewReader(data))
			return
		}
		multipartReader, err := r.MultipartReader()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		part, err := multipartReader.NextPart()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		data, err := io.ReadAll(part)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		fileID := strings.TrimPrefix(r.URL.Path, "/")
		uploaded.mu.Lock()
		taken := fileID == uploaded.taken
		if !taken {
			uploaded.data[fileID] = append([]byte(nil), data...)
			uploaded.gzip[fileID] = part.Header.Get("Content-Encoding") == "gzip"
		}
		uploaded.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if taken {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = io.WriteString(w, `{"error":"failed to write to local disk: mismatching cookie 1"}`)
			return
		}
		w.Header().Set("Content-MD5", part.Header.Get("Content-MD5")) // echoed, as a volume server does
		w.WriteHeader(http.StatusCreated)
		_, _ = fmt.Fprintf(w, `{"name":"chunk","size":%d}`, len(data))
	}))
	t.Cleanup(volumeServer.Close)

	volumeHost := strings.TrimPrefix(volumeServer.URL, "http://")
	uploaded.master = &inlineAppendFakeMaster{volumeHost: volumeHost}
	masterAddr := startFakeMasterServerForLeaderLookup(t, uploaded.master)
	dialOption := grpc.WithTransportCredentials(insecure.NewCredentials())
	masterClient := wdclient.NewMasterClient(
		dialOption,
		"test",
		cluster.FilerType,
		pb.ServerAddress("localhost:0"),
		"",
		"",
		*pb.NewServiceDiscoveryFromMap(map[string]pb.ServerAddress{"master": masterAddr}),
	)
	f.MasterClient = masterClient
	masterCtx, cancelMaster := context.WithCancel(context.Background())
	t.Cleanup(cancelMaster)
	go masterClient.KeepConnectedToMaster(masterCtx)

	waitCtx, cancelWait := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelWait()
	if masterClient.GetMaster(waitCtx) == "" {
		t.Fatal("fake master did not become available")
	}

	return &FilerServer{
		filer:          f,
		option:         &FilerOption{SaveToFilerLimit: saveToFilerLimit, MaxMB: maxMB},
		grpcDialOption: dialOption,
	}, uploaded
}

// inlineAppendDriftingStore commits a competing update right after the read
// that prepares an append, before the recheck ahead of the metadata commit.
type inlineAppendDriftingStore struct {
	*renameTestStore
	reads   int
	drifted bool
}

func (s *inlineAppendDriftingStore) FindEntry(ctx context.Context, path util.FullPath) (*filer.Entry, error) {
	entry, err := s.renameTestStore.FindEntry(ctx, path)
	if err == nil && entry != nil {
		s.reads++
		if s.reads == 2 && !s.drifted {
			s.drifted = true
			competing := entry.ShallowClone()
			competing.Content = append([]byte(nil), append(competing.Content, '!')...)
			competing.FileSize = uint64(len(competing.Content))
			if updateErr := s.renameTestStore.UpdateEntry(ctx, competing); updateErr != nil {
				return nil, updateErr
			}
		}
	}
	return entry, err
}

func TestFilerInlineAppendRejectsEntryChangedMidWrite(t *testing.T) {
	ctx := context.Background()
	const filePath = "/append.txt"
	store := newRenameTestStore()
	f := newRenameTestFiler(t, store)
	drifting := &inlineAppendDriftingStore{renameTestStore: store}
	f.Store = filer.NewFilerStoreWrapper(drifting)
	if err := store.InsertEntry(ctx, &filer.Entry{
		FullPath: util.FullPath(filePath),
		Attr: filer.Attr{
			Mtime:    time.Unix(1, 0),
			Crtime:   time.Unix(1, 0),
			FileSize: 4,
		},
		Content: []byte("old-"),
	}); err != nil {
		t.Fatalf("insert inline entry: %v", err)
	}

	fs := &FilerServer{filer: f, option: &FilerOption{SaveToFilerLimit: 64, MaxMB: 1}}
	r := httptest.NewRequest(http.MethodPut, filePath+"?op=append", strings.NewReader("new"))
	if _, err, _ := fs.saveMetaData(ctx, r, "append.txt", "", &operation.StorageOption{}, 4, nil, nil, 3, []byte("new")); err == nil {
		t.Fatal("append succeeded despite the entry changing before commit")
	}

	unchanged, err := store.FindEntry(ctx, util.FullPath(filePath))
	if err != nil {
		t.Fatalf("find entry after rejected append: %v", err)
	}
	if string(unchanged.Content) != "old-!" {
		t.Fatalf("rejected append overwrote the competing write: %q", unchanged.Content)
	}
}

func TestFilerChunkAppendWithExtendedHeaders(t *testing.T) {
	ctx := context.Background()
	const filePath = "/chunked.txt"
	oldChunk := &filer_pb.FileChunk{FileId: "1,00000001", Offset: 0, Size: 4}
	newChunk := &filer_pb.FileChunk{FileId: "1,00000002", Offset: 0, Size: 3}
	store := newRenameTestStore()
	f := newRenameTestFiler(t, store)
	if err := store.InsertEntry(ctx, &filer.Entry{
		FullPath: util.FullPath(filePath),
		Attr: filer.Attr{
			Mtime:    time.Unix(1, 0),
			Crtime:   time.Unix(1, 0),
			FileSize: 4,
		},
		Chunks:   []*filer_pb.FileChunk{oldChunk},
		Extended: map[string][]byte{"existing": []byte("value")},
	}); err != nil {
		t.Fatalf("insert chunk-backed entry: %v", err)
	}

	fs := &FilerServer{filer: f, option: &FilerOption{SaveToFilerLimit: 12, MaxMB: 1}}
	r := httptest.NewRequest(http.MethodPut, filePath+"?op=append", strings.NewReader("new"))
	r.Header.Set("Cache-Control", "max-age=60")
	result, err, _ := fs.saveMetaData(ctx, r, "chunked.txt", "", &operation.StorageOption{}, 4, nil, []*filer_pb.FileChunk{newChunk}, 3, nil)
	if err != nil {
		t.Fatalf("append with extended-attribute header: %v", err)
	}
	if result == nil || result.Size != 7 {
		t.Fatalf("append result=%#v, want size 7", result)
	}
}
