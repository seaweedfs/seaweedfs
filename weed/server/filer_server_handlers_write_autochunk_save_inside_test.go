package weed_server

import (
	"bytes"
	"context"
	"crypto/fips140"
	"errors"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/constants"
)

func TestFilerSaveInsidePutStoresInlineContent(t *testing.T) {
	ctx := context.Background()
	const filePath = "/etc/targets.json"
	content := []byte(`{"targets":[]}`)
	f := newRenameTestFiler(t, newRenameTestStore())
	fs, uploaded := newInlineAppendUploadServer(t, f, 0, 1)

	// GODEBUG=fips140=only refuses MD5, so the server neither checks nor reports one.
	md5Checked := !fips140.Enforced()
	wantMD5 := util.Md5(content)
	r := httptest.NewRequest(http.MethodPut, filePath, bytes.NewReader(content))
	if md5Checked {
		r.Header.Set("Content-Md5", util.Base64Encode(wantMD5))
	}
	recorder := httptest.NewRecorder()
	fs.autoChunk(ctx, recorder, r, r.ContentLength, &operation.StorageOption{SaveInside: true})
	if recorder.Code != http.StatusCreated {
		t.Fatalf("PUT status = %d, body %s", recorder.Code, recorder.Body.String())
	}
	if got := recorder.Header().Get("Content-MD5"); md5Checked && got != util.Base64Encode(wantMD5) {
		t.Fatalf("Content-MD5 = %q, want %q", got, util.Base64Encode(wantMD5))
	}
	if uploaded.count() != 0 {
		t.Fatalf("saveInside PUT uploaded %d chunks", uploaded.count())
	}
	saved, err := f.FindEntry(ctx, filePath)
	if err != nil {
		t.Fatalf("find saved entry: %v", err)
	}
	if !bytes.Equal(saved.Content, content) || len(saved.GetChunks()) != 0 || saved.FileSize != uint64(len(content)) {
		t.Fatalf("saved entry: content=%q chunks=%d size=%d, want inline %q", saved.Content, len(saved.GetChunks()), saved.FileSize, content)
	}
	if md5Checked && !bytes.Equal(saved.Md5, wantMD5) {
		t.Fatalf("saved MD5 = %x, want %x", saved.Md5, wantMD5)
	}
}

func TestFilerPutOutsideSaveInsideStillChunks(t *testing.T) {
	ctx := context.Background()
	const filePath = "/data/targets.json"
	content := []byte(`{"targets":[]}`)
	f := newRenameTestFiler(t, newRenameTestStore())
	fs, uploaded := newInlineAppendUploadServer(t, f, 0, 1)

	r := httptest.NewRequest(http.MethodPut, filePath, bytes.NewReader(content))
	recorder := httptest.NewRecorder()
	fs.autoChunk(ctx, recorder, r, r.ContentLength, &operation.StorageOption{})
	if recorder.Code != http.StatusCreated {
		t.Fatalf("PUT status = %d, body %s", recorder.Code, recorder.Body.String())
	}
	saved, err := f.FindEntry(ctx, filePath)
	if err != nil {
		t.Fatalf("find saved entry: %v", err)
	}
	if len(saved.Content) != 0 || len(saved.GetChunks()) != 1 || uploaded.count() != 1 {
		t.Fatalf("saved entry: content=%q chunks=%d uploaded=%d, want one chunk", saved.Content, len(saved.GetChunks()), uploaded.count())
	}
}

func TestFilerSaveInsidePutRejectsBadDigest(t *testing.T) {
	if fips140.Enforced() {
		t.Skip("GODEBUG=fips140=only refuses MD5")
	}
	ctx := context.Background()
	const filePath = "/etc/targets.json"
	f := newRenameTestFiler(t, newRenameTestStore())
	fs := &FilerServer{filer: f, option: &FilerOption{MaxMB: 1}}

	r := httptest.NewRequest(http.MethodPut, filePath, bytes.NewReader([]byte(`{"targets":[]}`)))
	r.Header.Set("Content-Md5", util.Base64Encode([]byte("not the digest")))
	recorder := httptest.NewRecorder()
	fs.autoChunk(ctx, recorder, r, r.ContentLength, &operation.StorageOption{SaveInside: true})
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("bad digest status = %d, want %d", recorder.Code, http.StatusBadRequest)
	}
	if _, err := f.FindEntry(ctx, filePath); !errors.Is(err, filer_pb.ErrNotFound) {
		t.Fatalf("bad digest still saved the entry: %v", err)
	}
}

// A saveInside PUT rejects what a saveInside POST rejects: appending to a
// chunked file, and an offset into content that is always written whole.
func TestFilerSaveInsidePutPartialWritesRejected(t *testing.T) {
	ctx := context.Background()
	const filePath = "/etc/chunked.json"
	store := newRenameTestStore()
	f := newRenameTestFiler(t, store)
	if err := store.InsertEntry(ctx, &filer.Entry{
		FullPath: util.FullPath(filePath),
		Attr:     filer.Attr{Mtime: time.Unix(1, 0), Crtime: time.Unix(1, 0), FileSize: 4},
		Chunks:   []*filer_pb.FileChunk{{FileId: "1,00000001", Offset: 0, Size: 4}},
	}); err != nil {
		t.Fatalf("insert chunk-backed entry: %v", err)
	}
	fs := &FilerServer{filer: f, option: &FilerOption{MaxMB: 1}}

	for _, query := range []string{"?op=append", "?offset=2"} {
		r := httptest.NewRequest(http.MethodPut, filePath+query, bytes.NewReader([]byte("new")))
		recorder := httptest.NewRecorder()
		fs.autoChunk(ctx, recorder, r, r.ContentLength, &operation.StorageOption{SaveInside: true})
		if recorder.Code != http.StatusBadRequest {
			t.Fatalf("%s status = %d, want %d: %s", query, recorder.Code, http.StatusBadRequest, recorder.Body.String())
		}
		unchanged, err := f.FindEntry(ctx, filePath)
		if err != nil {
			t.Fatalf("find entry: %v", err)
		}
		if unchanged.FileSize != 4 || len(unchanged.GetChunks()) != 1 || len(unchanged.Content) != 0 {
			t.Fatalf("%s changed the entry: size=%d chunks=%d content=%q", query, unchanged.FileSize, len(unchanged.GetChunks()), unchanged.Content)
		}
	}
}

// A malformed ?offset is the client's mistake on both the inline and the chunk
// path, answered 400 before anything is read or stored.
func TestFilerPutInvalidOffsetIsBadRequest(t *testing.T) {
	ctx := context.Background()
	f := newRenameTestFiler(t, newRenameTestStore())
	fs := &FilerServer{filer: f, option: &FilerOption{MaxMB: 1}}

	cases := []struct {
		target     string
		saveInside bool
	}{
		{"/etc/a.json?offset=-1", true},
		{"/etc/a.json?offset=abc", true},
		{"/etc/a.json?offset=99999999999999999999", true},
		{"/etc/a.json?offset=", true},
		{"/data/a.bin?offset=-1", false},
		{"/data/a.bin?offset=abc", false},
		{"/data/a.bin?offset=99999999999999999999", false},
		{"/data/a.bin?op=append&offset=5", false},
	}
	for _, tc := range cases {
		r := httptest.NewRequest(http.MethodPut, tc.target, bytes.NewReader([]byte("x")))
		recorder := httptest.NewRecorder()
		fs.autoChunk(ctx, recorder, r, r.ContentLength, &operation.StorageOption{SaveInside: tc.saveInside})
		if recorder.Code != http.StatusBadRequest || !strings.Contains(recorder.Body.String(), constants.ErrMsgInvalidOffset) {
			t.Fatalf("%s: status %d body %s, want 400 invalid offset", tc.target, recorder.Code, recorder.Body.String())
		}
	}

	r := httptest.NewRequest(http.MethodPut, "/etc/a.json?offset=0", bytes.NewReader([]byte("x")))
	recorder := httptest.NewRecorder()
	fs.autoChunk(ctx, recorder, r, r.ContentLength, &operation.StorageOption{SaveInside: true})
	if recorder.Code != http.StatusCreated {
		t.Fatalf("offset=0: status %d body %s, want 201", recorder.Code, recorder.Body.String())
	}
	saved, err := f.FindEntry(ctx, "/etc/a.json")
	if err != nil || !bytes.Equal(saved.Content, []byte("x")) {
		t.Fatalf("offset=0 entry = %v, %v; want inline content", saved, err)
	}
}

// A body stored inline is held in memory whole, so it is bounded: at the bound
// it is stored, one byte over it is refused with 413 whether or not its length
// was declared, and nothing is stored.
func TestFilerSaveInsideBodyIsBounded(t *testing.T) {
	ctx := context.Background()
	f := newRenameTestFiler(t, newRenameTestStore())
	fs := &FilerServer{filer: f, option: &FilerOption{MaxMB: 1}}
	atLimit := bytes.Repeat([]byte("a"), saveInsideMaxBytes)
	overLimit := append(atLimit, 'b')

	r := httptest.NewRequest(http.MethodPut, "/etc/at-limit.json", bytes.NewReader(atLimit))
	recorder := httptest.NewRecorder()
	fs.autoChunk(ctx, recorder, r, r.ContentLength, &operation.StorageOption{SaveInside: true})
	if recorder.Code != http.StatusCreated {
		t.Fatalf("PUT at the bound: status %d, want 201", recorder.Code)
	}
	if saved, err := f.FindEntry(ctx, "/etc/at-limit.json"); err != nil || len(saved.Content) != saveInsideMaxBytes || len(saved.GetChunks()) != 0 {
		t.Fatalf("PUT at the bound was not stored inline: %v", err)
	}

	for _, tc := range []struct {
		name    string
		request func() *http.Request
	}{
		{"declared length", func() *http.Request {
			return httptest.NewRequest(http.MethodPut, "/etc/over.json", bytes.NewReader(overLimit))
		}},
		{"unknown length", func() *http.Request {
			r := httptest.NewRequest(http.MethodPut, "/etc/over.json", bytes.NewReader(overLimit))
			r.ContentLength = -1
			return r
		}},
		{"multipart POST", func() *http.Request {
			return saveInsideMultipartRequest(t, "/etc/", "over.json", overLimit)
		}},
	} {
		r := tc.request()
		recorder := httptest.NewRecorder()
		fs.autoChunk(ctx, recorder, r, r.ContentLength, &operation.StorageOption{SaveInside: true})
		if recorder.Code != http.StatusRequestEntityTooLarge || !strings.Contains(recorder.Body.String(), constants.ErrMsgSaveInsideTooLarge) {
			t.Fatalf("%s over the bound: status %d body %.200s, want 413", tc.name, recorder.Code, recorder.Body.String())
		}
		if _, err := f.FindEntry(ctx, "/etc/over.json"); !errors.Is(err, filer_pb.ErrNotFound) {
			t.Fatalf("%s over the bound stored an entry: %v", tc.name, err)
		}
	}
}

// Only entries in /etc are kept inline: a sibling such as /etcd-backup/ holds
// ordinary data and keeps the chunk path, while a multipart POST to the /etc
// directory itself lands a file inside it.
func TestFilerPutUnderEtcSiblingStillChunks(t *testing.T) {
	ctx := context.Background()
	content := []byte("snapshot")
	f := newRenameTestFiler(t, newRenameTestStore())
	fs, uploaded := newInlineAppendUploadServer(t, f, 0, 1)
	for _, tc := range []struct {
		target, saved string
		inline        bool
	}{
		{"/etc/targets.json", "/etc/targets.json", true},
		{"/etc", "/etc/posted.json", true},
		{"/etcd-backup/snap.db", "/etcd-backup/snap.db", false},
		{"/etcetera", "/etcetera", false},
	} {
		before := uploaded.count()
		r := httptest.NewRequest(http.MethodPut, tc.target, bytes.NewReader(content))
		if tc.target != tc.saved {
			r = saveInsideMultipartRequest(t, tc.target, path.Base(tc.saved), content)
		}
		recorder := httptest.NewRecorder()
		fs.PostHandler(recorder, r, r.ContentLength)
		if recorder.Code != http.StatusCreated {
			t.Fatalf("%s %s status = %d, body %s", r.Method, tc.target, recorder.Code, recorder.Body.String())
		}
		saved, err := f.FindEntry(ctx, util.FullPath(tc.saved))
		if err != nil {
			t.Fatalf("find %s: %v", tc.saved, err)
		}
		chunks := uploaded.count() - before
		if tc.inline && (!bytes.Equal(saved.Content, content) || len(saved.GetChunks()) != 0 || chunks != 0) {
			t.Fatalf("%s %s: content=%q chunks=%d uploaded=%d, want inline", r.Method, tc.target, saved.Content, len(saved.GetChunks()), chunks)
		}
		if !tc.inline && (len(saved.Content) != 0 || len(saved.GetChunks()) != 1 || chunks != 1) {
			t.Fatalf("%s %s: content=%q chunks=%d uploaded=%d, want one chunk", r.Method, tc.target, saved.Content, len(saved.GetChunks()), chunks)
		}
	}
}
