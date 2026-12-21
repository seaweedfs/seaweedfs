package weed_server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_sse"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_sse/ssetest"
)

// sseVolumeFiler answers volume lookups with the test volume server.
type sseVolumeFiler struct {
	storingFiler
	volume string
}

func (f sseVolumeFiler) LookupVolume(_ context.Context, req *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	resp := &filer_pb.LookupVolumeResponse{LocationsMap: map[string]*filer_pb.Locations{}}
	for _, vid := range req.VolumeIds {
		resp.LocationsMap[vid] = &filer_pb.Locations{Locations: []*filer_pb.Location{{Url: f.volume}}}
	}
	return resp, nil
}

type davSSES3Test struct {
	handler http.Handler
	fake    *webDavLockFiler
	plain   map[string][]byte // SSE-S3 objects by path
}

// newDavSSES3Test serves, through the WebDAV server, SSE-S3 objects in every
// layout S3 writes plus one written in ranges, next to the SSE-KMS, SSE-C
// and plain files of davSSEEntries.
func newDavSSES3Test(t *testing.T, km *s3_sse.SSES3KeyManager) *davSSES3Test {
	t.Helper()
	vol := ssetest.NewVolume(t)
	single, parts, small := ssetest.Random(t, 5000), [][]byte{ssetest.Random(t, 2100), ssetest.Random(t, 999)}, ssetest.Random(t, 45)
	overlapping, overlappingPlain := vol.Overlapping(t)
	objects := map[string]*filer_pb.Entry{
		"single":      vol.SinglePart(t, single, 1024, false),
		"multipart":   vol.Multipart(t, parts, 1024),
		"inline.txt":  ssetest.Inline(t, small),
		"empty":       ssetest.Empty(t),
		"manifest":    vol.Manifest(t, vol.SinglePart(t, single, 1024, false)),
		"cipher":      vol.SinglePart(t, single, 1024, true),
		"overlapping": overlapping,
	}
	plain := map[string][]byte{
		"single":      single,
		"multipart":   append(bytes.Clone(parts[0]), parts[1]...),
		"inline.txt":  small,
		"empty":       {},
		"manifest":    single,
		"cipher":      single,
		"overlapping": overlappingPlain,
	}
	entries := davSSEEntries()
	test := &davSSES3Test{plain: map[string][]byte{}}
	for name, e := range objects {
		e.Name = name
		entries["/buckets/b/"+name] = e
		test.plain["/buckets/b/"+name] = plain[name]
	}
	_, test.fake = newWebDavLockFS(t, entries)
	addr := startFakeWebDavFiler(t, sseVolumeFiler{storingFiler{test.fake}, vol.Addr()})
	ws, err := NewWebDavServer(&WebDavOption{
		Filer:          addr,
		GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		CacheDir:       t.TempDir(),
		MaxMB:          1,
		SSEKeyManager:  km,
	})
	if err != nil {
		t.Fatal(err)
	}
	test.handler = ws.Handler
	return test
}

func (d *davSSES3Test) serve(method, target string, header map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, "http://x"+target, nil)
	for k, v := range header {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	d.handler.ServeHTTP(rec, req)
	return rec
}

// With SSE enabled from [s3.sse], GET, Range GET and HEAD serve the plaintext
// of SSE-S3 objects S3 stored.
func TestWebDavSSES3Reads(t *testing.T) {
	km := ssetest.UseKEK(t)
	d := newDavSSES3Test(t, km)
	for p, want := range d.plain {
		t.Run(p, func(t *testing.T) {
			rec := d.serve(http.MethodGet, p, nil)
			if rec.Code != http.StatusOK || !bytes.Equal(rec.Body.Bytes(), want) {
				t.Fatalf("GET = %d, %d bytes, want 200 and the %d plaintext bytes", rec.Code, rec.Body.Len(), len(want))
			}
			rec = d.serve(http.MethodHead, p, nil)
			if rec.Code != http.StatusOK || rec.Header().Get("Content-Length") != strconv.Itoa(len(want)) || rec.Body.Len() != 0 {
				t.Fatalf("HEAD = %d, Content-Length %q, want 200 and %d", rec.Code, rec.Header().Get("Content-Length"), len(want))
			}
			// ranges that start and end inside AES blocks and cross chunks
			for _, r := range [][2]int{{0, 0}, {1, 30}, {1000, 1049}, {1023, 1024}, {2047, 3076}, {17, 4016}, {len(want) - 3, len(want) - 1}} {
				if r[0] < 0 || r[1] >= len(want) {
					continue
				}
				rec := d.serve(http.MethodGet, p, map[string]string{"Range": fmt.Sprintf("bytes=%d-%d", r[0], r[1])})
				if rec.Code != http.StatusPartialContent || !bytes.Equal(rec.Body.Bytes(), want[r[0]:r[1]+1]) {
					t.Fatalf("GET bytes=%d-%d = %d, %d bytes, want 206 and the plaintext", r[0], r[1], rec.Code, rec.Body.Len())
				}
			}
		})
	}
}

// SSE-S3 read support covers SSE-S3 reads only: SSE-KMS and SSE-C objects
// answer 403, and a COPY of an SSE-S3 object too, as WebDAV would store the
// copy unencrypted.
func TestWebDavSSEReadOnlyForSSES3(t *testing.T) {
	km := ssetest.UseKEK(t)
	d := newDavSSES3Test(t, km)
	for _, name := range []string{"sse-kms", "sse-c.bin"} {
		for _, method := range []string{http.MethodGet, http.MethodHead} {
			if rec := d.serve(method, "/buckets/b/"+name, nil); rec.Code != http.StatusForbidden {
				t.Errorf("%s %s = %d, want 403", method, name, rec.Code)
			}
		}
	}
	for p := range d.plain {
		for _, dst := range []string{"/buckets/b/copy", "/buckets/b/plain.txt"} {
			if rec := d.serve("COPY", p, map[string]string{"Destination": "http://x" + dst}); rec.Code != http.StatusForbidden {
				t.Errorf("COPY %s to %s = %d, want 403", p, dst, rec.Code)
			}
		}
	}
	if rec := d.serve("COPY", "/buckets/b", map[string]string{"Destination": "http://x/buckets/c"}); rec.Code != http.StatusForbidden {
		t.Errorf("COPY of a collection holding SSE-S3 objects = %d, want 403", rec.Code)
	}
	if deletes, _, creates := d.fake.counts(); deletes != 0 || creates != 0 {
		t.Fatalf("refused COPY requests: %d deletes, %d creates", deletes, creates)
	}
}

// A COPY's read refuses an encrypted source even when the COPY found it
// plain: S3 may have replaced it since.
func TestWebDavCopyReadRefusesSSES3Source(t *testing.T) {
	km := ssetest.UseKEK(t)
	d := newDavSSES3Test(t, km)
	fs := newTestDavFS(t, sseVolumeFiler{storingFiler{d.fake}, ""})
	fs.option.SSEKeyManager = km
	ctx := context.WithValue(context.Background(), putOutcomeKey{}, &putOutcome{copying: true})
	f := &WebDavFile{fs: fs, name: "/buckets/b/inline.txt", ctx: ctx}
	if n, err := f.Read(make([]byte, 16)); n != 0 || !errors.Is(err, errEncryptedContent) {
		t.Fatalf("COPY read of an SSE-S3 source = %d, %v, want errEncryptedContent", n, err)
	}
	f = &WebDavFile{fs: fs, name: "/buckets/b/inline.txt", ctx: context.Background()}
	if got, err := io.ReadAll(f); err != nil || !bytes.Equal(got, d.plain["/buckets/b/inline.txt"]) {
		t.Fatalf("plain read = %q, %v", got, err)
	}
}

// A COPY's read refuses a remote-only source that the remote cache returns
// SSE-S3 encrypted, before any of its plaintext is read.
func TestWebDavCopyReadRefusesCachedSSES3Source(t *testing.T) {
	km := ssetest.UseKEK(t)
	fs, _ := newRemoteCacheFS(t, func(cached *filer_pb.Entry) (*filer_pb.Entry, error) {
		enc := ssetest.Inline(t, bytes.Repeat([]byte("s"), len(remoteObject)))
		enc.Name, enc.RemoteEntry = cached.Name, cached.RemoteEntry
		return enc, nil
	})
	fs.option.SSEKeyManager = km
	ctx := context.WithValue(context.Background(), putOutcomeKey{}, &putOutcome{copying: true})
	f := &WebDavFile{fs: fs, name: "/buckets/b/remote.bin", ctx: ctx}
	if n, err := f.Read(make([]byte, 64)); n != 0 || !errors.Is(err, errEncryptedContent) {
		t.Fatalf("COPY read of a source cached as SSE-S3 = %d, %v, want errEncryptedContent", n, err)
	}
}

// Without SSE enabled from [s3.sse], a KEK that S3 in the same process loaded
// changes nothing: SSE-S3 objects stay refused.
func TestWebDavSSES3RefusedWithoutSSE(t *testing.T) {
	ssetest.UseKEK(t)
	d := newDavSSES3Test(t, nil)
	for p := range d.plain {
		for _, method := range []string{http.MethodGet, http.MethodHead} {
			if rec := d.serve(method, p, map[string]string{"Range": "bytes=0-2"}); rec.Code != http.StatusForbidden {
				t.Errorf("%s %s = %d, want 403", method, p, rec.Code)
			}
		}
	}
}

// PROPFIND must not advertise oc:checksums for an encrypted inline file: its
// inline Content is ciphertext, and a stored MD5 must not be disclosed either.
func TestWebDavEncryptedInlineOmitsChecksums(t *testing.T) {
	km := ssetest.UseKEK(t)
	for _, tc := range []struct {
		name string
		km   *s3_sse.SSES3KeyManager
	}{
		{"sse=false", nil},
		{"sse=true", km},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := newDavSSES3Test(t, tc.km)
			d.fake.mu.Lock()
			d.fake.entries["/buckets/b/inline.txt"].Attributes.Md5 = bytes.Repeat([]byte{0xab}, 16)
			d.fake.mu.Unlock()
			const body = `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:oc="http://owncloud.org/ns"><d:prop><oc:checksums/></d:prop></d:propfind>`
			req := httptest.NewRequest("PROPFIND", "http://x/buckets/b/inline.txt", strings.NewReader(body))
			req.Header.Set("Depth", "0")
			rec := httptest.NewRecorder()
			d.handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusMultiStatus {
				t.Fatalf("PROPFIND = %d: %s", rec.Code, rec.Body.String())
			}
			if strings.Contains(rec.Body.String(), "<checksum ") || strings.Contains(rec.Body.String(), "MD5:") || !strings.Contains(rec.Body.String(), "HTTP/1.1 404 Not Found") {
				t.Fatalf("PROPFIND disclosed a checksum for encrypted inline file:\n%s", rec.Body.String())
			}
		})
	}
}
