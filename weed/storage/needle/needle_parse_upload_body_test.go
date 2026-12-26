package needle

import (
	"bytes"
	"crypto/rand"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"testing"
)

// A write holds no more memory than the Content-Length the volume server
// charges it: bytes.Buffer.ReadFrom grew a buffer the body filled exactly to
// twice the body's size.
func TestParseUploadHoldsNoMoreThanTheContentLength(t *testing.T) {
	const sizeLimit = 256 << 20
	// Random bytes: a compressible body would be gzipped after the read.
	payload := make([]byte, 8<<20)
	rand.Read(payload)

	multipartRequest := func() *http.Request {
		var body bytes.Buffer
		w := multipart.NewWriter(&body)
		part, err := w.CreateFormFile("file", "chunk.bin")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := part.Write(payload); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		r := httptest.NewRequest(http.MethodPost, "http://volume/3,01637037d6", &body)
		r.Header.Set("Content-Type", w.FormDataContentType())
		return r
	}
	plainRequest := func() *http.Request {
		r := httptest.NewRequest(http.MethodPost, "http://volume/3,01637037d6", bytes.NewReader(payload))
		r.Header.Set("Content-Type", "application/octet-stream")
		return r
	}
	unknownLengthRequest := func() *http.Request {
		r := plainRequest()
		r.Body = io.NopCloser(bytes.NewReader(payload))
		r.ContentLength = -1
		return r
	}

	for _, tc := range []struct {
		name    string
		request func() *http.Request
		maxCap  func(r *http.Request) int
	}{
		{"multipart", multipartRequest, func(r *http.Request) int { return int(r.ContentLength) }},
		{"plain body", plainRequest, func(r *http.Request) int { return int(r.ContentLength) }},
		// No length to go by: the buffer doubles, but never for a body that
		// filled it exactly.
		{"unknown length", unknownLengthRequest, func(*http.Request) int { return len(payload) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := tc.request()
			buf := new(bytes.Buffer)
			pu, err := ParseUpload(r, sizeLimit, buf)
			if err != nil {
				t.Fatalf("ParseUpload: %v", err)
			}
			if !bytes.Equal(pu.Data, payload) {
				t.Fatalf("parsed %d bytes, want the %d byte payload", len(pu.Data), len(payload))
			}
			if max := tc.maxCap(r); buf.Cap() > max {
				t.Fatalf("buffer cap %d holding %d bytes, want at most %d", buf.Cap(), len(pu.Data), max)
			}
		})
	}
}

// The size limit is still enforced.
func TestParseUploadRefusesABodyOverTheLimit(t *testing.T) {
	r := httptest.NewRequest(http.MethodPost, "http://volume/3,01637037d6", bytes.NewReader(make([]byte, 1025)))
	r.Header.Set("Content-Type", "application/octet-stream")
	if _, err := ParseUpload(r, 1024, new(bytes.Buffer)); err == nil {
		t.Fatal("a 1025 byte body passed a 1024 byte limit")
	}
	r = httptest.NewRequest(http.MethodPost, "http://volume/3,01637037d6", bytes.NewReader(make([]byte, 1024)))
	r.Header.Set("Content-Type", "application/octet-stream")
	if _, err := ParseUpload(r, 1024, new(bytes.Buffer)); err != nil {
		t.Fatalf("a body at the limit was refused: %v", err)
	}
}

// A size limit larger than a buffer can hold, as a limit of 2 GiB or more on a
// 32-bit build: a body that fills the largest buffer is over the limit, not cut
// to fit it.
func TestReadUploadBodyRefusesABodyLargerThanTheBuffer(t *testing.T) {
	const sizeLimit, maxBuffer = 4096, 1024
	for _, tc := range []struct {
		name string
		body int
		want int64
	}{
		{"fills the buffer", maxBuffer + 500, sizeLimit + 1},
		{"fits the buffer", maxBuffer - 1, maxBuffer - 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n, err := readUploadBodyUpTo(new(bytes.Buffer), bytes.NewReader(make([]byte, tc.body)), sizeLimit, int64(tc.body), maxBuffer)
			if err != nil || n != tc.want {
				t.Fatalf("read %d, err %v, want %d", n, err, tc.want)
			}
		})
	}
}

func TestParseUploadReplicaKeepsTheStoredName(t *testing.T) {
	for _, tc := range []struct{ query, want string }{
		{"", "b.txt"},
		{"?type=replicate", `a\b.txt`},
	} {
		var body bytes.Buffer
		w := multipart.NewWriter(&body)
		part, err := w.CreateFormFile("file", `a\b.txt`)
		if err != nil {
			t.Fatal(err)
		}
		part.Write([]byte("data"))
		w.Close()
		r := httptest.NewRequest(http.MethodPost, "http://volume/3,01637037d6"+tc.query, &body)
		r.Header.Set("Content-Type", w.FormDataContentType())
		pu, err := ParseUpload(r, 1024, new(bytes.Buffer))
		if err != nil {
			t.Fatal(err)
		}
		if pu.FileName != tc.want {
			t.Errorf("%q: name %q, want %q", tc.query, pu.FileName, tc.want)
		}
	}
}
