package s3api

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/md5"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

func TestStreamCopyChunkRangeFsync(t *testing.T) {
	util_http.InitGlobalHttpClient()
	payload := bytes.Repeat([]byte("copy data"), 512)
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(payload)
	}))
	defer source.Close()

	for _, tc := range []struct {
		name      string
		fsync     bool
		wantQuery string
		status    int
		wantErr   bool
	}{
		{"without sync", false, "", http.StatusCreated, false},
		{"durable copy", true, "true", http.StatusCreated, false},
		{"durable write fails", true, "true", http.StatusInternalServerError, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			destination := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if got := r.URL.Query().Get("fsync"); got != tc.wantQuery {
					t.Errorf("upload fsync=%q, want %q", got, tc.wantQuery)
				}
				reader, err := r.MultipartReader()
				if err != nil {
					t.Error(err)
					http.Error(w, "invalid upload", http.StatusBadRequest)
					return
				}
				part, err := reader.NextPart()
				if err != nil {
					t.Error(err)
					http.Error(w, "missing data", http.StatusBadRequest)
					return
				}
				data, err := io.ReadAll(part)
				if err != nil || !bytes.Equal(data, payload) {
					t.Errorf("copied payload differs: %v", err)
				}
				w.WriteHeader(tc.status)
				_, _ = fmt.Fprintf(w, `{"size":%d}`, len(payload))
			}))
			defer destination.Close()
			assign := &filer_pb.AssignVolumeResponse{
				FileId:   "1,test",
				Location: &filer_pb.Location{Url: strings.TrimPrefix(destination.URL, "http://")},
				Fsync:    tc.fsync,
			}
			err := (&S3ApiServer{}).streamCopyChunkRange(context.Background(), []string{source.URL},
				assign.FileId, 0, int64(len(payload)), true, assign, nil, "")
			if (err != nil) != tc.wantErr {
				t.Fatalf("stream copy error=%v, wantErr=%v", err, tc.wantErr)
			}
		})
	}
}

// A replica that cannot serve the chunk (it is missing the needle, errors out,
// or is down) must not fail the copy while another replica holds the data.
func TestStreamCopyChunkRangeFallsBackToNextReplica(t *testing.T) {
	util_http.InitGlobalHttpClient()
	payload := bytes.Repeat([]byte("copy data"), 512)
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(payload)
	}))
	defer healthy.Close()
	missing := httptest.NewServer(http.NotFoundHandler())
	defer missing.Close()
	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "disk error", http.StatusInternalServerError)
	}))
	defer failing.Close()
	hanging := hangingServer(t)
	// a closed server's port can be handed to a later test server
	downURL := "http://127.0.0.1:1"
	short := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", fmt.Sprint(len(payload)/2))
		_, _ = w.Write(payload[:len(payload)/2])
	}))
	defer short.Close()

	for _, tc := range []struct {
		name      string
		sources   []string
		wantErr   string
		wantWrite bool
	}{
		{"first replica misses the needle", []string{missing.URL, healthy.URL}, "", true},
		{"first replica errors", []string{failing.URL, healthy.URL}, "", true},
		{"first replica is down", []string{downURL, healthy.URL}, "", true},
		{"first replica hangs", []string{hanging.URL, healthy.URL}, "", true},
		{"healthy replica is last of three", []string{missing.URL, downURL, healthy.URL}, "", true},
		{"first replica serves a shorter needle", []string{short.URL, healthy.URL}, "", true},
		{"only replica serves a shorter needle", []string{short.URL}, fmt.Sprintf("of %d bytes", len(payload)), false},
		{"no replica has the needle", []string{missing.URL, missing.URL}, "404", false},
		{"no source location", nil, "no source location", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var uploads int
			destination := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				uploads++
				reader, err := r.MultipartReader()
				if err != nil {
					t.Error(err)
					http.Error(w, "invalid upload", http.StatusBadRequest)
					return
				}
				part, err := reader.NextPart()
				if err != nil {
					t.Error(err)
					http.Error(w, "missing data", http.StatusBadRequest)
					return
				}
				data, err := io.ReadAll(part)
				if err != nil || !bytes.Equal(data, payload) {
					t.Errorf("copied payload differs: %v", err)
				}
				w.WriteHeader(http.StatusCreated)
				_, _ = fmt.Fprintf(w, `{"size":%d}`, len(payload))
			}))
			defer destination.Close()
			assign := &filer_pb.AssignVolumeResponse{
				FileId:   "1,test",
				Location: &filer_pb.Location{Url: strings.TrimPrefix(destination.URL, "http://")},
			}
			start := time.Now()
			err := (&S3ApiServer{}).streamCopyChunkRange(context.Background(), tc.sources,
				assign.FileId, 0, int64(len(payload)), true, assign, nil, "")
			if took := time.Since(start); took > 5*time.Second {
				t.Errorf("the copy waited %v for a replica", took)
			}
			if tc.wantErr == "" && err != nil {
				t.Fatalf("stream copy: %v", err)
			}
			if tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)) {
				t.Fatalf("stream copy error=%v, want it to mention %q", err, tc.wantErr)
			}
			if wrote := uploads > 0; wrote != tc.wantWrite {
				t.Fatalf("destination uploads=%d, wantWrite=%v", uploads, tc.wantWrite)
			}
		})
	}
}

// hangingServer takes requests and never answers.
func hangingServer(t *testing.T) *httptest.Server {
	hanging := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	t.Cleanup(hanging.Close)
	return hanging
}

// The buffered copy path (encrypted or rewritten chunks) reads the source the
// same way and must fall back to the next replica too, without mixing bytes
// from a replica that failed part-way.
func TestDownloadChunkDataFallsBackToNextReplica(t *testing.T) {
	util_http.InitGlobalHttpClient()
	payload := bytes.Repeat([]byte("chunk"), 1024)
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(payload))
	}))
	defer healthy.Close()
	missing := httptest.NewServer(http.NotFoundHandler())
	defer missing.Close()
	// claims the full length, sends half, then drops the connection
	truncated := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", fmt.Sprint(len(payload)))
		w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", len(payload)-1, len(payload)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(payload[:len(payload)/2])
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		if hj, ok := w.(http.Hijacker); ok {
			if conn, _, err := hj.Hijack(); err == nil {
				conn.Close()
			}
		}
	}))
	defer truncated.Close()
	// holds a shorter needle, so the range comes back clamped with a clean end
	short := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(payload[:len(payload)/2]))
	}))
	defer short.Close()

	s3a := &S3ApiServer{}
	for _, tc := range []struct {
		name    string
		sources []string
		wantErr bool
	}{
		{"first replica misses the needle", []string{missing.URL, healthy.URL}, false},
		{"first replica breaks off mid-chunk", []string{truncated.URL, healthy.URL}, false},
		{"first replica hangs", []string{hangingServer(t).URL, healthy.URL}, false},
		{"first replica serves a shorter needle", []string{short.URL, healthy.URL}, false},
		{"only replica serves a shorter needle", []string{short.URL}, true},
		{"no replica has the needle", []string{missing.URL, missing.URL}, true},
		{"no source location", nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			start := time.Now()
			data, err := s3a.downloadChunkData(tc.sources, "1,test", 0, int64(len(payload)), nil)
			if took := time.Since(start); took > 5*time.Second {
				t.Errorf("the download waited %v for a replica", took)
			}
			if (err != nil) != tc.wantErr {
				t.Fatalf("download error=%v, wantErr=%v", err, tc.wantErr)
			}
			if !tc.wantErr && !bytes.Equal(data, payload) {
				t.Fatalf("downloaded %d bytes that differ from the %d-byte chunk", len(data), len(payload))
			}
		})
	}
}

// An encrypted chunk is copied as ciphertext, so a replica whose needle is
// cut short or diverged must be skipped rather than stored as the copy.
func TestDownloadChunkDataSkipsUndecryptableReplica(t *testing.T) {
	util_http.InitGlobalHttpClient()
	plaintext := bytes.Repeat([]byte("secret chunk"), 512)
	key := util.GenCipherKey()
	ciphertext, err := util.Encrypt(plaintext, key)
	if err != nil {
		t.Fatal(err)
	}
	foreign, err := util.Encrypt(plaintext, util.GenCipherKey())
	if err != nil {
		t.Fatal(err)
	}
	serve := func(data []byte) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(data))
		}))
	}
	healthy := serve(ciphertext)
	defer healthy.Close()
	short := serve(ciphertext[:len(ciphertext)-7])
	defer short.Close()
	diverged := serve(foreign)
	defer diverged.Close()

	s3a := &S3ApiServer{}
	for _, tc := range []struct {
		name    string
		sources []string
		wantErr string
	}{
		{"first replica serves a shorter needle", []string{short.URL, healthy.URL}, ""},
		{"first replica serves a diverged needle", []string{diverged.URL, healthy.URL}, ""},
		{"first replica hangs", []string{hangingServer(t).URL, healthy.URL}, ""},
		{"only replica serves a shorter needle", []string{short.URL}, "do not decrypt"},
		{"no replica decrypts", []string{diverged.URL, short.URL}, "do not decrypt"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			start := time.Now()
			data, err := s3a.downloadChunkData(tc.sources, "1,test", 0, int64(len(plaintext)), key)
			if took := time.Since(start); took > 5*time.Second {
				t.Errorf("the download waited %v for a replica", took)
			}
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("download error=%v, want it to mention %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("download: %v", err)
			}
			if !bytes.Equal(data, ciphertext) {
				t.Fatalf("downloaded %d bytes that differ from the %d-byte ciphertext", len(data), len(ciphertext))
			}
		})
	}
}

// A buffered copy (encrypted or rewritten chunks) whose source the volume
// servers refused for load is told to slow down, as a streamed copy is; a
// source that only failed is an InternalError.
func TestBufferedCopyAnswersSlowDownWhenSourceRefused(t *testing.T) {
	util_http.InitGlobalHttpClient()
	answer := func(status int) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, http.StatusText(status), status)
		}))
	}
	busy := answer(http.StatusTooManyRequests)
	defer busy.Close()
	lowOnMemory := answer(http.StatusServiceUnavailable)
	defer lowOnMemory.Close()
	failing := answer(http.StatusInternalServerError)
	defer failing.Close()

	s3a := &S3ApiServer{}
	for _, tc := range []struct {
		name    string
		sources []string
		want    s3err.ErrorCode
	}{
		{"every replica refused", []string{busy.URL, lowOnMemory.URL}, s3err.ErrTooManyRequest},
		{"the only replica is low on memory", []string{lowOnMemory.URL}, s3err.ErrTooManyRequest},
		// the refusing replica may serve the chunk on a retry
		{"one replica refused and another failed", []string{failing.URL, busy.URL}, s3err.ErrTooManyRequest},
		{"every replica failed", []string{failing.URL, failing.URL}, s3err.ErrInternalError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := s3a.downloadChunkData(tc.sources, "1,test", 0, 4096, nil)
			if err == nil {
				t.Fatal("the download succeeded, want it to fail")
			}
			err = fmt.Errorf("download chunk data: %w", err)
			if got := s3a.mapCopyErrorToS3Error(err); got != tc.want {
				t.Fatalf("copy error %v maps to %v, want %v", err, got, tc.want)
			}
		})
	}
}

func TestVolumeLocationUrls(t *testing.T) {
	got := volumeLocationUrls([]*filer_pb.Location{{Url: "a:8080"}, {Url: ""}, nil, {Url: "b:8080"}}, "3,01637037d6")
	want := []string{"http://a:8080/3,01637037d6", "http://b:8080/3,01637037d6"}
	if len(got) != len(want) {
		t.Fatalf("urls=%v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("urls=%v, want %v", got, want)
		}
	}
}

// TestStreamCopyChunkRange_ContentLocation checks that the streaming chunk
// copy (used for unencrypted CopyObject and UploadPartCopy) records the
// destination object path on the new needle.
func TestStreamCopyChunkRange_ContentLocation(t *testing.T) {
	util_http.InitGlobalHttpClient()

	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "hello")
	}))
	defer src.Close()

	var got string
	dst := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Get("Seaweed-Content-Location")
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, `{"size":5}`)
	}))
	defer dst.Close()

	assign := &filer_pb.AssignVolumeResponse{
		FileId:   "3,01",
		Location: &filer_pb.Location{Url: strings.TrimPrefix(dst.URL, "http://")},
	}
	s3a := &S3ApiServer{}
	if err := s3a.streamCopyChunkRange(context.Background(), []string{src.URL}, "2,01", 0, 5, true, assign, nil, "/buckets/b/a b"); err != nil {
		t.Fatalf("stream copy: %v", err)
	}
	if got != "/buckets/b/a%20b" {
		t.Errorf("Seaweed-Content-Location = %q, want %q", got, "/buckets/b/a%20b")
	}
}

// copyUpload is what a destination volume received for one streamed copy.
type copyUpload struct {
	contentLength    int64
	transferEncoding []string
	bodyLen          int
	data             []byte
	contentEncoding  string
	err              error
}

// recordCopyUploads serves as a destination volume and reports each upload,
// complete or not, on the returned channel.
func recordCopyUploads(t *testing.T) (*httptest.Server, chan copyUpload) {
	uploads := make(chan copyUpload, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got := copyUpload{contentLength: r.ContentLength, transferEncoding: r.TransferEncoding}
		raw, err := io.ReadAll(r.Body)
		got.bodyLen = len(raw)
		if err == nil {
			got.err = func() error {
				_, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
				if err != nil {
					return err
				}
				part, err := multipart.NewReader(bytes.NewReader(raw), params["boundary"]).NextRawPart()
				if err != nil {
					return err
				}
				got.contentEncoding = part.Header.Get("Content-Encoding")
				got.data, err = io.ReadAll(part)
				return err
			}()
		} else {
			got.err = err
		}
		uploads <- got
		if got.err != nil {
			http.Error(w, got.err.Error(), http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = fmt.Fprintf(w, `{"size":%d}`, len(got.data))
	}))
	t.Cleanup(server.Close)
	return server, uploads
}

// A copied chunk goes out with its exact length whenever the source sent one,
// so the destination volume can charge its upload limit for the bytes that
// are coming rather than for the largest file it accepts. Only a source of
// unknown length leaves the upload chunked.
func TestStreamCopyChunkRangeSendsLength(t *testing.T) {
	util_http.InitGlobalHttpClient()
	chunk := bytes.Repeat([]byte("0123456789abcdef"), 64<<10)
	var gzipped bytes.Buffer
	gw := gzip.NewWriter(&gzipped)
	_, _ = gw.Write(chunk)
	if err := gw.Close(); err != nil {
		t.Fatal(err)
	}
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/gzip":
			w.Header().Set("Content-Encoding", "gzip")
			w.Header().Set("Content-Length", fmt.Sprint(gzipped.Len()))
			_, _ = w.Write(gzipped.Bytes())
		case "/unknown":
			// headers sent before any byte: the response is chunked
			w.(http.Flusher).Flush()
			_, _ = w.Write(chunk)
		default:
			http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(chunk))
		}
	}))
	defer source.Close()

	for _, tc := range []struct {
		name         string
		path         string
		offset, size int64
		isFullChunk  bool
		wantData     []byte
		wantEncoding string
		wantLength   bool
	}{
		{"whole chunk", "/", 0, int64(len(chunk)), true, chunk, "", true},
		{"gzipped chunk", "/gzip", 0, int64(len(chunk)), true, gzipped.Bytes(), "gzip", true},
		{"range of a chunk", "/", 1000, 300000, false, chunk[1000:301000], "", true},
		{"source of unknown length", "/unknown", 0, int64(len(chunk)), true, chunk, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			destination, uploads := recordCopyUploads(t)
			assign := &filer_pb.AssignVolumeResponse{
				FileId:   "3,01",
				Location: &filer_pb.Location{Url: strings.TrimPrefix(destination.URL, "http://")},
			}
			digest := md5.New()
			if err := (&S3ApiServer{}).streamCopyChunkRange(context.Background(), []string{source.URL + tc.path},
				"2,01", tc.offset, tc.size, tc.isFullChunk, assign, digest, "/buckets/b/k"); err != nil {
				t.Fatalf("stream copy: %v", err)
			}
			got := <-uploads
			if got.err != nil {
				t.Fatalf("destination could not read the upload: %v", got.err)
			}
			if tc.wantLength {
				if got.contentLength != int64(got.bodyLen) || len(got.transferEncoding) != 0 {
					t.Errorf("upload Content-Length=%d Transfer-Encoding=%v for a %d-byte body, want the exact length and no chunking",
						got.contentLength, got.transferEncoding, got.bodyLen)
				}
			} else if got.contentLength != -1 || len(got.transferEncoding) != 1 || got.transferEncoding[0] != "chunked" {
				t.Errorf("upload Content-Length=%d Transfer-Encoding=%v, want chunked", got.contentLength, got.transferEncoding)
			}
			if !bytes.Equal(got.data, tc.wantData) {
				t.Errorf("stored %d bytes that differ from the %d bytes copied", len(got.data), len(tc.wantData))
			}
			if got.contentEncoding != tc.wantEncoding {
				t.Errorf("stored Content-Encoding %q, want %q", got.contentEncoding, tc.wantEncoding)
			}
			// gzipped bytes are not the content, so they never reach the digest
			wantDigest := md5.Sum(tc.wantData)
			if tc.wantEncoding != "" {
				wantDigest = md5.Sum(nil)
			}
			if !bytes.Equal(digest.Sum(nil), wantDigest[:]) {
				t.Errorf("digest does not match the copied content")
			}
		})
	}
}

// A source that breaks off before the length it announced fails the copy as
// a source failure, which another volume cannot cure, and the destination is
// never handed a whole chunk to store.
func TestStreamCopyChunkRangeShortSource(t *testing.T) {
	util_http.InitGlobalHttpClient()
	chunk := bytes.Repeat([]byte("0123456789abcdef"), 64<<10)
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", fmt.Sprint(len(chunk)))
		_, _ = w.Write(chunk[:len(chunk)/2])
		w.(http.Flusher).Flush()
		if conn, _, err := w.(http.Hijacker).Hijack(); err == nil {
			conn.Close()
		}
	}))
	defer source.Close()
	destination, uploads := recordCopyUploads(t)
	assign := &filer_pb.AssignVolumeResponse{
		FileId:   "3,01",
		Location: &filer_pb.Location{Url: strings.TrimPrefix(destination.URL, "http://")},
	}

	err := (&S3ApiServer{}).streamCopyChunkRange(context.Background(), []string{source.URL},
		"2,01", 0, int64(len(chunk)), true, assign, nil, "/buckets/b/k")
	if err == nil || !strings.Contains(err.Error(), "read "+source.URL) {
		t.Fatalf("stream copy error=%v, want a read error of the source", err)
	}
	var ue *copyUploadError
	if errors.As(err, &ue) {
		t.Fatalf("a short source was reported as a failed upload, which would be retried on another volume: %v", err)
	}
	// Close waits for the destination's handler, if the upload reached it.
	destination.Close()
	close(uploads)
	for got := range uploads {
		if got.err == nil {
			t.Fatalf("destination received a complete upload of %d bytes", len(got.data))
		}
	}
}
