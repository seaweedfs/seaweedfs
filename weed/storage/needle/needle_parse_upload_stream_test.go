package needle

import (
	"bytes"
	"compress/gzip"
	"crypto/md5"
	"encoding/base64"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"runtime"
	"testing"
)

// TestParseUpload_GzipStreamCount: a gzipped upload is measured and checked
// without holding its uncompressed bytes.
func TestParseUpload_GzipStreamCount(t *testing.T) {
	const uncompressedSize = 4 * 1024 * 1024 // 4 MiB
	uncompressed := make([]byte, uncompressedSize)
	for i := range uncompressed {
		uncompressed[i] = byte(i*31 + 7)
	}
	gzipped := gzipBytes(t, uncompressed)
	uncompressedMD5 := base64.StdEncoding.EncodeToString(md5sum(uncompressed))

	cases := []struct {
		name      string
		md5OnPart string
		md5OnReq  string
		crcOnReq  string
	}{
		{name: "no checksum"},
		{name: "CRC32C", crcOnReq: ContentCrc32c(uncompressed)},
		{name: "MD5 on part", md5OnPart: uncompressedMD5},
		{name: "MD5 on request", md5OnReq: uncompressedMD5},
	}

	// Warm the gzip.Reader sync.Pool so per-test alloc is steady-state.
	if _, err := ParseUpload(buildGzipReq(t, gzipped, "", ""), 256<<20, &bytes.Buffer{}); err != nil {
		t.Fatalf("warmup ParseUpload: %v", err)
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			req := buildGzipReq(t, gzipped, c.md5OnPart, c.md5OnReq)
			if c.crcOnReq != "" {
				req.Header.Set(ContentCrc32cHeader, c.crcOnReq)
			}

			runtime.GC()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)

			pu, err := ParseUpload(req, 256<<20, &bytes.Buffer{})

			runtime.ReadMemStats(&after)
			allocated := after.TotalAlloc - before.TotalAlloc

			if err != nil {
				t.Fatalf("ParseUpload: %v", err)
			}
			if pu.OriginalDataSize != uncompressedSize {
				t.Errorf("OriginalDataSize=%d, want %d", pu.OriginalDataSize, uncompressedSize)
			}

			if allocated > uint64(uncompressedSize) {
				t.Errorf("allocated %d, bound %d", allocated, uncompressedSize)
			}
			t.Logf("allocated=%d bytes (gzipped=%d, uncompressed=%d)",
				allocated, len(gzipped), uncompressedSize)
		})
	}
}

func TestParseUploadUsesDiscoveredFilePartContentType(t *testing.T) {
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)

	fieldHeader := make(textproto.MIMEHeader)
	fieldHeader.Set("Content-Disposition", `form-data; name="description"`)
	fieldHeader.Set("Content-Type", "text/plain")
	field, err := mw.CreatePart(fieldHeader)
	if err != nil {
		t.Fatalf("create field part: %v", err)
	}
	if _, err := field.Write([]byte("metadata")); err != nil {
		t.Fatalf("write field part: %v", err)
	}

	fileHeader := make(textproto.MIMEHeader)
	fileHeader.Set("Content-Disposition", `form-data; name="file"; filename="file.dat"`)
	fileHeader.Set("Content-Type", "application/x-seaweed-test")
	filePart, err := mw.CreatePart(fileHeader)
	if err != nil {
		t.Fatalf("create file part: %v", err)
	}
	if _, err := filePart.Write([]byte("payload")); err != nil {
		t.Fatalf("write file part: %v", err)
	}
	if err := mw.Close(); err != nil {
		t.Fatalf("close multipart writer: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "/upload", bytes.NewReader(body.Bytes()))
	req.Header.Set("Content-Type", mw.FormDataContentType())

	pu, err := ParseUpload(req, 1024, &bytes.Buffer{})
	if err != nil {
		t.Fatalf("ParseUpload: %v", err)
	}
	if pu.FileName != "file.dat" {
		t.Fatalf("FileName = %q, want file.dat", pu.FileName)
	}
	if pu.MimeType != "application/x-seaweed-test" {
		t.Fatalf("MimeType = %q, want application/x-seaweed-test", pu.MimeType)
	}
}

func gzipBytes(t *testing.T, in []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	if _, err := gw.Write(in); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := gw.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	return buf.Bytes()
}

func md5sum(in []byte) []byte {
	h := md5.New()
	h.Write(in)
	return h.Sum(nil)
}

func buildGzipReq(t *testing.T, body []byte, md5OnPart, md5OnReq string) *http.Request {
	t.Helper()
	var bodyBuf bytes.Buffer
	mw := multipart.NewWriter(&bodyBuf)
	h := make(textproto.MIMEHeader)
	h.Set("Content-Disposition", `form-data; name="file"; filename="test.bin"`)
	h.Set("Content-Encoding", "gzip")
	if md5OnPart != "" {
		h.Set("Content-MD5", md5OnPart)
	}
	fw, err := mw.CreatePart(h)
	if err != nil {
		t.Fatalf("CreatePart: %v", err)
	}
	if _, err := fw.Write(body); err != nil {
		t.Fatalf("write part: %v", err)
	}
	if err := mw.Close(); err != nil {
		t.Fatalf("close mw: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, "/upload", bytes.NewReader(bodyBuf.Bytes()))
	req.Header.Set("Content-Type", mw.FormDataContentType())
	req.ContentLength = int64(bodyBuf.Len())
	if md5OnReq != "" {
		req.Header.Set("Content-MD5", md5OnReq)
	}
	return req
}

func TestParseUploadRetainsReplicaControls(t *testing.T) {
	for _, fieldFirst := range []bool{true, false} {
		for _, query := range []string{"", "?type=client&fsync=false", "?type=&fsync="} {
			var body bytes.Buffer
			writer := multipart.NewWriter(&body)
			fields := func() {
				if err := writer.WriteField("type", "replicate"); err != nil {
					t.Fatal(err)
				}
				if err := writer.WriteField("fsync", "true"); err != nil {
					t.Fatal(err)
				}
			}
			if fieldFirst {
				fields()
			}
			file, err := writer.CreateFormFile("file", "data.bin")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := file.Write([]byte("payload")); err != nil {
				t.Fatal(err)
			}
			if !fieldFirst {
				fields()
			}
			if err := writer.Close(); err != nil {
				t.Fatal(err)
			}
			request := httptest.NewRequest(http.MethodPost, "/1,12345678"+query, &body)
			request.Header.Set("Content-Type", writer.FormDataContentType())
			upload, err := ParseUpload(request, 1024, &bytes.Buffer{})
			if err != nil {
				t.Fatal(err)
			}
			if string(upload.Data) != "payload" {
				t.Fatalf("file data = %q", upload.Data)
			}
			for name, want := range map[string]string{"type": "replicate", "fsync": "true"} {
				if request.URL.Query().Has(name) {
					want = request.URL.Query().Get(name)
				}
				if got := request.FormValue(name); got != want {
					t.Fatalf("field-first=%v query=%q %s=%q, want %q", fieldFirst, query, name, got, want)
				}
			}
		}
	}
}

// A gzipped upload is measured by what it expands to.
func TestParseUploadLimitsTheUncompressedSize(t *testing.T) {
	const sizeLimit = 1 << 20
	for _, tc := range []struct {
		size    int
		wantErr string
	}{
		{sizeLimit, ""},
		{sizeLimit + 1, "file over the limited 1048576 bytes"},
		{64 * sizeLimit, "file over the limited 1048576 bytes"},
	} {
		data := make([]byte, tc.size)
		gzipped := gzipBytes(t, data)
		dataMd5 := base64.StdEncoding.EncodeToString(md5sum(data))
		raw := func(header, value string) *http.Request {
			req := httptest.NewRequest(http.MethodPut, "/3,01637037d6", bytes.NewReader(gzipped))
			req.Header.Set("Content-Encoding", "gzip")
			if header != "" {
				req.Header.Set(header, value)
			}
			return req
		}
		for name, req := range map[string]*http.Request{
			"multipart":             buildGzipReq(t, gzipped, "", ""),
			"multipart, part's md5": buildGzipReq(t, gzipped, dataMd5, ""),
			"multipart, md5":        buildGzipReq(t, gzipped, "", dataMd5),
			"raw":                   raw("", ""),
			"raw, md5":              raw("Content-MD5", dataMd5),
			"raw, crc32c":           raw(ContentCrc32cHeader, ContentCrc32c(data)),
		} {
			pu, err := ParseUpload(req, sizeLimit, &bytes.Buffer{})
			if tc.wantErr != "" {
				if err == nil || err.Error() != tc.wantErr {
					t.Errorf("%s of %d bytes: %v, want %q", name, tc.size, err, tc.wantErr)
				}
			} else if err != nil || pu.OriginalDataSize != tc.size {
				t.Errorf("%s of %d bytes: size %d, %v", name, tc.size, pu.OriginalDataSize, err)
			}
		}
	}
}
