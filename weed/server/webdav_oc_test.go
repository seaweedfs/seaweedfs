package weed_server

import (
	"context"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"golang.org/x/net/webdav"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

func TestParseOCMtime(t *testing.T) {
	for in, want := range map[string]int64{
		"":                0,
		"1577836800":      1577836800,
		" 1577836800.75 ": 1577836800,
		"-5":              0,
		"0":               0,
		"yesterday":       0,
		"1e300":           0,
	} {
		if got := parseOCMtime(in); got != want {
			t.Errorf("parseOCMtime(%q) = %d, want %d", in, got, want)
		}
	}
}

func newTestDavFS(t *testing.T, impl filer_pb.SeaweedFilerServer) *WebDavFileSystem {
	return &WebDavFileSystem{option: &WebDavOption{
		Filer:          startFakeWebDavFiler(t, impl),
		GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
	}}
}

func davHandler(fs webdav.FileSystem) http.Handler {
	return copyMoveGuardHandler{fs: fs, next: &webdav.Handler{FileSystem: fs, LockSystem: webdav.NewMemLS()}}
}

// an empty PUT never writes, so the mtime has to land at create
func TestPutKeepsOCMtime(t *testing.T) {
	filer := &createRecordingFiler{dirs: map[string]bool{"/": true}}
	h := davHandler(newTestDavFS(t, filer))

	req := httptest.NewRequest("PUT", "/f.txt", strings.NewReader(""))
	req.Header.Set("X-OC-Mtime", "1577836800")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("PUT = %d, want 201", rec.Code)
	}
	if got := filer.req.Entry.Attributes.Mtime; got != 1577836800 {
		t.Errorf("stored mtime = %d, want 1577836800", got)
	}
	if got := rec.Header().Get("X-OC-Mtime"); got != "accepted" {
		t.Errorf("X-OC-Mtime response = %q, want accepted", got)
	}
}

func TestPutWithoutOCMtimeUsesNow(t *testing.T) {
	filer := &createRecordingFiler{dirs: map[string]bool{"/": true}}
	h := davHandler(newTestDavFS(t, filer))

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("PUT", "/f.txt", strings.NewReader("")))

	if filer.req.Entry.Attributes.Mtime < 1700000000 {
		t.Errorf("stored mtime = %d, want the upload time", filer.req.Entry.Attributes.Mtime)
	}
	if got := rec.Header().Get("X-OC-Mtime"); got != "" {
		t.Errorf("X-OC-Mtime response = %q without a request header", got)
	}
}

func TestCloseAppliesOCMtime(t *testing.T) {
	outcome := &putOutcome{mtime: 1577836800}
	ctx := context.WithValue(context.Background(), putOutcomeKey{}, outcome)
	if got := putMtime(ctx); got != 1577836800 {
		t.Errorf("putMtime = %d, want the X-OC-Mtime", got)
	}
	if got := putMtime(context.Background()); got < 1700000000 {
		t.Errorf("putMtime without a PUT = %d, want now", got)
	}
}

func propfind(t *testing.T, h http.Handler, name, body string) string {
	t.Helper()
	req := httptest.NewRequest("PROPFIND", name, strings.NewReader(body))
	req.Header.Set("Depth", "0")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMultiStatus {
		t.Fatalf("PROPFIND %s = %d, want 207", name, rec.Code)
	}
	return rec.Body.String()
}

const ocChecksumsPropfind = `<?xml version="1.0"?>
<d:propfind xmlns:d="DAV:" xmlns:oc="http://owncloud.org/ns"><d:prop><d:getlastmodified/><oc:checksums/></d:prop></d:propfind>`

func TestPropfindReportsOCChecksum(t *testing.T) {
	md5 := []byte{0x5d, 0x41, 0x40, 0x2a, 0xbc, 0x4b, 0x2a, 0x76, 0xb9, 0x71, 0x9d, 0x91, 0x10, 0x17, 0xc5, 0x92}
	filer := &deleteRecordingFiler{existing: &filer_pb.Entry{
		Name:       "f.txt",
		Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 5, Md5: md5},
		Chunks:     []*filer_pb.FileChunk{{FileId: "1,01", Size: 5}},
	}}
	h := davHandler(newTestDavFS(t, filer))

	body := propfind(t, h, "/f.txt", ocChecksumsPropfind)
	if !strings.Contains(body, "MD5:5d41402abc4b2a76b9719d911017c592") {
		t.Errorf("PROPFIND lacks the MD5 checksum:\n%s", body)
	}
}

func TestPropfindOmitsUnknownChecksum(t *testing.T) {
	// a chunked upload: the filer has no whole-content MD5
	filer := &deleteRecordingFiler{existing: &filer_pb.Entry{
		Name:       "f.txt",
		Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 5},
		Chunks:     []*filer_pb.FileChunk{{FileId: "1,01", Size: 5, ETag: "XUFAKrxLKna5cZ2REBfFkg=="}},
	}}
	h := davHandler(newTestDavFS(t, filer))

	body := propfind(t, h, "/f.txt", ocChecksumsPropfind)
	if strings.Contains(body, "MD5:") {
		t.Errorf("PROPFIND reports a checksum the filer does not have:\n%s", body)
	}
}

func TestProppatchStillForbidden(t *testing.T) {
	filer := &deleteRecordingFiler{existing: &filer_pb.Entry{
		Name:       "f.txt",
		Attributes: &filer_pb.FuseAttributes{FileMode: 0644, Md5: make([]byte, 16)},
	}}
	h := davHandler(newTestDavFS(t, filer))

	req := httptest.NewRequest("PROPPATCH", "/f.txt", strings.NewReader(`<?xml version="1.0"?>
<d:propertyupdate xmlns:d="DAV:" xmlns:oc="http://owncloud.org/ns"><d:set><d:prop><oc:checksums>x</oc:checksums></d:prop></d:set></d:propertyupdate>`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if !strings.Contains(rec.Body.String(), "403") {
		t.Errorf("PROPPATCH was not refused:\n%s", rec.Body.String())
	}
}

func TestWriteRecordsContentMd5(t *testing.T) {
	newFile := func(created bool) *WebDavFile {
		return &WebDavFile{created: created, entry: &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{}}}
	}
	write := func(f *WebDavFile, off int64, data string) {
		f.off = off
		f.hashWrite([]byte(data))
		f.off += int64(len(data))
		if size := uint64(f.off); size > f.entry.Attributes.FileSize {
			f.entry.Attributes.FileSize = size
		}
	}

	f := newFile(true)
	write(f, 0, "hel")
	write(f, 3, "lo")
	if got := hex.EncodeToString(f.contentMd5()); got != "5d41402abc4b2a76b9719d911017c592" {
		t.Errorf("in-order write MD5 = %q", got)
	}

	f = newFile(true)
	write(f, 3, "lo")
	write(f, 0, "hel")
	if f.contentMd5() != nil {
		t.Error("out-of-order write got an MD5")
	}

	// a file opened without creating it may already hold other bytes
	f = newFile(false)
	write(f, 0, "hello")
	if f.contentMd5() != nil {
		t.Error("write into an existing file got an MD5")
	}
}
