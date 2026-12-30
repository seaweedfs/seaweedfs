package source

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

func TestMain(m *testing.M) {
	util_http.InitGlobalHttpClient()
	os.Exit(m.Run())
}

func TestDownloadFile_NoOffset(t *testing.T) {
	testData := []byte("0123456789abcdefghij")

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") != "" {
			t.Error("Range header should not be set when offset is 0")
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Write(testData)
	}))
	defer server.Close()

	_, _, resp, err := util_http.DownloadFile(server.URL, "")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(data, testData) {
		t.Fatalf("expected %q, got %q", testData, data)
	}
}

func TestDownloadFile_WithOffset(t *testing.T) {
	testData := []byte("0123456789abcdefghij")

	var receivedRange string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedRange = r.Header.Get("Range")
		var offset int
		fmt.Sscanf(receivedRange, "bytes=%d-", &offset)
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", offset, len(testData)-1, len(testData)))
		w.WriteHeader(http.StatusPartialContent)
		w.Write(testData[offset:])
	}))
	defer server.Close()

	_, _, resp, err := util_http.DownloadFile(server.URL, "", 10)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if receivedRange != "bytes=10-" {
		t.Fatalf("expected Range header %q, got %q", "bytes=10-", receivedRange)
	}
	if resp.StatusCode != http.StatusPartialContent {
		t.Fatalf("expected status 206, got %d", resp.StatusCode)
	}

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(data, testData[10:]) {
		t.Fatalf("expected %q, got %q", testData[10:], data)
	}
}

func TestDownloadFile_RejectsIgnoredRange(t *testing.T) {
	// Server ignores Range header and returns 200 OK with full body
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("full body"))
	}))
	defer server.Close()

	_, _, _, err := util_http.DownloadFile(server.URL, "", 100)
	if err == nil {
		t.Fatal("expected error when server ignores Range and returns 200")
	}
}

func TestDownloadFile_ContentDisposition(t *testing.T) {
	for _, tc := range []struct {
		header string
		want   string
	}{
		{`attachment; filename="test.txt"`, "test.txt"},
		{`inline; filename="a; \"b\".txt"; size=10`, `a; "b".txt`},
		{`inline; filename=resume.txt; filename*=utf-8''r%C3%A9sum%C3%A9%205.txt`, "résumé 5.txt"},
		{`inline; filename="unfinished`, ""},
		{`inline; filename*=utf-8''dir%5Cfile.txt`, ""},
	} {
		t.Run(tc.header, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Disposition", tc.header)
				w.Write([]byte("data"))
			}))
			defer server.Close()

			filename, _, resp, err := util_http.DownloadFile(server.URL, "")
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if filename != tc.want {
				t.Fatalf("expected filename %q, got %q", tc.want, filename)
			}
		})
	}
}

// TestDownloadFile_PartialReadThenResume simulates a connection drop
// after partial data, then resumes from the offset. Verifies the combined
// data matches the original.
func TestDownloadFile_PartialReadThenResume(t *testing.T) {
	testData := bytes.Repeat([]byte("abcdefghij"), 100) // 1000 bytes
	dropAfter := 500

	var requestNum atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := requestNum.Add(1)
		rangeHeader := r.Header.Get("Range")

		if n == 1 && rangeHeader == "" {
			// First request: write partial data then kill the connection
			hj, ok := w.(http.Hijacker)
			if !ok {
				t.Error("server doesn't support hijacking")
				return
			}
			conn, buf, _ := hj.Hijack()
			fmt.Fprintf(buf, "HTTP/1.1 200 OK\r\n")
			fmt.Fprintf(buf, "Content-Length: %d\r\n", len(testData))
			fmt.Fprintf(buf, "Content-Type: application/octet-stream\r\n")
			fmt.Fprintf(buf, "\r\n")
			buf.Write(testData[:dropAfter])
			buf.Flush()
			conn.Close()
			return
		}

		// Resume request with Range
		var offset int
		fmt.Sscanf(rangeHeader, "bytes=%d-", &offset)
		w.Header().Set("Content-Range",
			fmt.Sprintf("bytes %d-%d/%d", offset, len(testData)-1, len(testData)))
		w.WriteHeader(http.StatusPartialContent)
		w.Write(testData[offset:])
	}))
	defer server.Close()

	// First read — should get partial data + error
	_, _, resp1, err := util_http.DownloadFile(server.URL, "")
	if err != nil {
		t.Fatal(err)
	}
	partialData, readErr := io.ReadAll(resp1.Body)
	resp1.Body.Close()
	if readErr == nil {
		t.Fatal("expected error from truncated response")
	}
	if len(partialData) == 0 {
		t.Fatal("expected some partial data")
	}
	if !bytes.Equal(partialData, testData[:len(partialData)]) {
		t.Fatal("partial data doesn't match beginning of original")
	}

	// Resume from where we left off
	_, _, resp2, err := util_http.DownloadFile(server.URL, "", int64(len(partialData)))
	if err != nil {
		t.Fatal(err)
	}
	defer resp2.Body.Close()
	remainingData, readErr := io.ReadAll(resp2.Body)
	if readErr != nil {
		t.Fatalf("unexpected error on resume: %v", readErr)
	}

	// Combined data must match original
	fullData := append(partialData, remainingData...)
	if !bytes.Equal(fullData, testData) {
		t.Fatalf("combined data mismatch: got %d bytes, want %d", len(fullData), len(testData))
	}
}

// TestDownloadFile_GzipPartialReadThenResume verifies the tricky case
// where the first response is gzip-encoded (and Go's HTTP client auto-
// decompresses it), but the resume request gets uncompressed data (because
// Go doesn't add Accept-Encoding when Range is set). The combined
// decompressed bytes must still match the original.
func TestDownloadFile_GzipPartialReadThenResume(t *testing.T) {
	testData := bytes.Repeat([]byte("hello world gzip test "), 100) // ~2200 bytes

	// Pre-compress
	var compressed bytes.Buffer
	gz := gzip.NewWriter(&compressed)
	gz.Write(testData)
	gz.Close()
	compressedData := compressed.Bytes()
	dropAfter := len(compressedData) / 2

	var requestNum atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := requestNum.Add(1)
		rangeHeader := r.Header.Get("Range")
		acceptsGzip := r.Header.Get("Accept-Encoding") != ""

		if n == 1 && acceptsGzip && rangeHeader == "" {
			// First request: serve gzip-encoded response, drop mid-stream.
			// Go's HTTP client auto-added Accept-Encoding: gzip (no Range),
			// so it will auto-decompress and strip the Content-Encoding header.
			hj, ok := w.(http.Hijacker)
			if !ok {
				t.Error("server doesn't support hijacking")
				return
			}
			conn, buf, _ := hj.Hijack()
			fmt.Fprintf(buf, "HTTP/1.1 200 OK\r\n")
			fmt.Fprintf(buf, "Content-Encoding: gzip\r\n")
			fmt.Fprintf(buf, "Content-Length: %d\r\n", len(compressedData))
			fmt.Fprintf(buf, "Content-Type: application/octet-stream\r\n")
			fmt.Fprintf(buf, "\r\n")
			buf.Write(compressedData[:dropAfter])
			buf.Flush()
			conn.Close()
			return
		}

		// Resume request: Range is set, Go did NOT add Accept-Encoding,
		// so we serve decompressed data from the requested offset —
		// mimicking what the volume server does when the client doesn't
		// advertise gzip support.
		var offset int
		fmt.Sscanf(rangeHeader, "bytes=%d-", &offset)
		remaining := testData[offset:]
		w.Header().Set("Content-Range",
			fmt.Sprintf("bytes %d-%d/%d", offset, len(testData)-1, len(testData)))
		w.Header().Set("Content-Type", "application/octet-stream")
		w.WriteHeader(http.StatusPartialContent)
		w.Write(remaining)
	}))
	defer server.Close()

	// First read: Go auto-decompresses; truncated stream → error + partial data
	_, _, resp1, err := util_http.DownloadFile(server.URL, "")
	if err != nil {
		t.Fatal(err)
	}
	partialData, readErr := io.ReadAll(resp1.Body)
	resp1.Body.Close()
	if readErr == nil {
		t.Fatal("expected error from truncated gzip response")
	}
	if len(partialData) == 0 {
		t.Fatal("expected some decompressed partial data")
	}
	// Partial decompressed data must match the beginning of the original
	if !bytes.Equal(partialData, testData[:len(partialData)]) {
		t.Fatalf("partial decompressed data doesn't match original (got %d bytes)", len(partialData))
	}

	// Resume: offset is in the *decompressed* domain.
	// The server (like the volume server) decompresses and serves from that offset.
	_, _, resp2, err := util_http.DownloadFile(server.URL, "", int64(len(partialData)))
	if err != nil {
		t.Fatal(err)
	}
	defer resp2.Body.Close()
	remainingData, readErr := io.ReadAll(resp2.Body)
	if readErr != nil {
		t.Fatalf("unexpected error on resume: %v", readErr)
	}

	fullData := append(partialData, remainingData...)
	if !bytes.Equal(fullData, testData) {
		t.Fatalf("combined data mismatch: got %d bytes, want %d", len(fullData), len(testData))
	}
}

// lookupFilerServer answers volume lookups with a fixed set of locations, so a
// test can hand ReadPart several replicas, or none at all.
type lookupFilerServer struct {
	filer_pb.UnimplementedSeaweedFilerServer
	locations []string
	err       error
}

func (s *lookupFilerServer) LookupVolume(ctx context.Context, req *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	if s.err != nil {
		return nil, s.err
	}
	locationsMap := make(map[string]*filer_pb.Locations)
	for _, vid := range req.VolumeIds {
		if len(s.locations) == 0 {
			continue
		}
		locations := &filer_pb.Locations{}
		for _, url := range s.locations {
			locations.Locations = append(locations.Locations, &filer_pb.Location{Url: url})
		}
		locationsMap[vid] = locations
	}
	return &filer_pb.LookupVolumeResponse{LocationsMap: locationsMap}, nil
}

func startLookupFiler(t *testing.T, locations ...string) *FilerSource {
	t.Helper()
	return startLookupFilerServer(t, &lookupFilerServer{locations: locations})
}

func startLookupFilerServer(t *testing.T, lookupServer *lookupFilerServer) *FilerSource {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, lookupServer)
	go server.Serve(listener)
	t.Cleanup(func() { server.Stop(); pb.InvalidateGrpcConnection(listener.Addr().String()) })

	address := listener.Addr().String()
	filerSource := &FilerSource{}
	if err := filerSource.DoInitialize(address, address, "/", false); err != nil {
		t.Fatalf("DoInitialize: %v", err)
	}
	filerSource.SetGrpcDialOption(grpc.WithTransportCredentials(insecure.NewCredentials()))
	return filerSource
}

// A volume the source cluster no longer has must be reported as ErrVolumeNotFound,
// not as an untyped message the caller can only string-match.
func TestLookupFileIdVolumeNotFound(t *testing.T) {
	filerSource := startLookupFiler(t)

	_, err := filerSource.LookupFileId(context.Background(), "5617,01abc")
	if !errors.Is(err, ErrVolumeNotFound) {
		t.Fatalf("expected ErrVolumeNotFound, got %v", err)
	}
}

// A filer reports a volume its master does not know as an error, so only the
// status text arrives. The master's answer must be told apart from a lookup the
// master never answered, which says nothing about the volume.
func TestLookupFileIdErrorFromFiler(t *testing.T) {
	for _, tc := range []struct {
		name, message string
		notFound      bool
	}{
		{"master does not know the volume", "provider lookup failed: master volume lookup errors: volume 5617: volume id 5617 not found\nvolume 5617 not found", true},
		{"master gave no answer", "provider lookup failed: no answer to the volume lookup: no master available\nvolume 5617 not found", false},
		{"no answer, filer without the marker", "provider lookup failed: no master available\nvolume 5617 not found", false},
		{"another volume", "provider lookup failed: master volume lookup errors: volume 15617: volume id 15617 not found", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			filerSource := startLookupFilerServer(t, &lookupFilerServer{err: errors.New(tc.message)})
			_, err := filerSource.LookupFileId(context.Background(), "5617,01abc")
			if err == nil || errors.Is(err, ErrVolumeNotFound) != tc.notFound {
				t.Fatalf("ErrVolumeNotFound: want %t, got error %v", tc.notFound, err)
			}
		})
	}
}

// A lookup that timed out is worth another try, so the caller must see the status.
func TestReadPartKeepsTheStatusOfAFailedLookup(t *testing.T) {
	timeout := status.Error(codes.DeadlineExceeded, "context deadline exceeded")
	filerSource := startLookupFilerServer(t, &lookupFilerServer{err: timeout})
	_, _, _, err := filerSource.ReadPart("5617,01abc", 0)
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}
}

// A replica answering 404 is a failed read, not an empty file: ReadPart must move
// on to the next replica instead of handing the error page back as content.
func TestReadPartSkipsNotFoundReplica(t *testing.T) {
	const body = "chunk bytes"

	gone := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "Not Found", http.StatusNotFound)
	}))
	defer gone.Close()
	live := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(body))
	}))
	defer live.Close()

	filerSource := startLookupFiler(t,
		strings.TrimPrefix(gone.URL, "http://"), strings.TrimPrefix(live.URL, "http://"))

	_, _, resp, err := filerSource.ReadPart("5617,01abc", 0)
	if err != nil {
		t.Fatalf("ReadPart: %v", err)
	}
	defer util_http.CloseResponse(resp)
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	if string(data) != body {
		t.Fatalf("got %q, want %q", data, body)
	}
}

// Every replica gone: the caller must see a not-found error it can act on, and no
// response left open behind it.
func TestReadPartAllReplicasNotFound(t *testing.T) {
	var hits atomic.Int32
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		http.Error(w, "Not Found", http.StatusNotFound)
	})
	gone := httptest.NewServer(handler)
	defer gone.Close()
	second := httptest.NewServer(handler)
	defer second.Close()

	filerSource := startLookupFiler(t, strings.TrimPrefix(gone.URL, "http://"), strings.TrimPrefix(second.URL, "http://"))

	_, _, resp, err := filerSource.ReadPart("5617,01abc", 0)
	if !errors.Is(err, util_http.ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
	if !errors.Is(err, ErrChunkNotFound) {
		t.Fatalf("all replicas answered 404, expected ErrChunkNotFound, got %v", err)
	}
	if hits.Load() != 2 {
		t.Fatalf("expected every replica to be tried, got %d requests", hits.Load())
	}
	if resp != nil {
		t.Fatal("expected no response alongside the error")
	}
}

// A 404 from one replica cannot rule out a chunk held by another replica that
// failed to answer. Preserve the other failure regardless of replica order.
func TestReadPartPreservesReplicaFailure(t *testing.T) {
	gone := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "Not Found", http.StatusNotFound)
	}))
	defer gone.Close()
	for _, tc := range []struct {
		name        string
		status      int
		unreachable bool
	}{
		{http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable, false},
		{http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized, false},
		{"connection refused", http.StatusServiceUnavailable, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			failed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
			}))
			defer failed.Close()
			failedAddr := strings.TrimPrefix(failed.URL, "http://")
			goneAddr := strings.TrimPrefix(gone.URL, "http://")
			// Both filers listen before the replica closes, so neither takes its freed port.
			filerSources := []*FilerSource{
				startLookupFiler(t, failedAddr, goneAddr),
				startLookupFiler(t, goneAddr, failedAddr),
			}
			if tc.unreachable {
				failed.Close()
			}
			for _, filerSource := range filerSources {
				_, _, resp, err := filerSource.ReadPart("5617,01abc", 0)
				if err == nil || !strings.Contains(err.Error(), tc.name) {
					t.Fatalf("expected replica failure %s, got %v", tc.name, err)
				}
				if errors.Is(err, ErrChunkNotFound) || errors.Is(err, util_http.ErrNotFound) {
					t.Fatalf("a failed replica must not count as a missing chunk: %v", err)
				}
				if resp != nil {
					t.Fatal("expected no response alongside the error")
				}
			}
		})
	}
}

// A proxied 404 without X-Volume-Not-Local is the needle lookup's answer: every
// volume-level 404 carries the marker, so this is a confirmed missing chunk.
func TestReadPartProxyNotFoundIsConfirmedChunkMissing(t *testing.T) {
	gone := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "Not Found", http.StatusNotFound)
	}))
	defer gone.Close()
	address := strings.TrimPrefix(gone.URL, "http://")
	filerSource := &FilerSource{}
	if err := filerSource.DoInitialize(address, address, "/", true); err != nil {
		t.Fatal(err)
	}
	_, _, resp, err := filerSource.ReadPart("5617,01abc", 0)
	if !errors.Is(err, util_http.ErrNotFound) || !errors.Is(err, ErrChunkNotFound) {
		t.Fatalf("an unmarked proxied 404 must be a confirmed missing chunk: %v", err)
	}
	if errors.Is(err, ErrVolumeNotFound) {
		t.Fatalf("an unmarked proxied 404 must not be a missing volume: %v", err)
	}
	if resp != nil {
		t.Fatal("expected no response alongside the error")
	}
}

// A proxied 404 marked X-Volume-Not-Local: no-location is the source having no
// server for the volume, not a missing needle, whether read from the start or
// resuming.
func TestReadPartProxyVolumeNotFound(t *testing.T) {
	for _, tc := range []struct {
		name   string
		offset int64
	}{
		{"no offset", 0},
		{"resuming from an offset", 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("X-Volume-Not-Local", "no-location")
				http.Error(w, "Not Found", http.StatusNotFound)
			}))
			defer server.Close()
			address := strings.TrimPrefix(server.URL, "http://")
			filerSource := &FilerSource{}
			if err := filerSource.DoInitialize(address, address, "/", true); err != nil {
				t.Fatal(err)
			}
			_, _, resp, err := filerSource.ReadPart("5617,01abc", tc.offset)
			if !errors.Is(err, ErrVolumeNotFound) {
				t.Fatalf("a marked proxied 404 must be ErrVolumeNotFound, got %v", err)
			}
			if errors.Is(err, ErrChunkNotFound) {
				t.Fatalf("a volume-level 404 must not be a confirmed missing chunk: %v", err)
			}
			if resp != nil {
				t.Fatal("expected no response alongside the error")
			}
		})
	}
}

// A volume-level 404 that only marks this server as not holding the volume (a
// forwarded read, -readMode=local, a redirect-mode lookup failure, or a volume
// mounted during the lookup) sends X-Volume-Not-Local: true without knowing
// whether another server holds it, so it stays ambiguous.
func TestReadPartProxyNotLocalOnlyIsUnconfirmed(t *testing.T) {
	gone := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Volume-Not-Local", "true")
		http.Error(w, "Not Found", http.StatusNotFound)
	}))
	defer gone.Close()
	address := strings.TrimPrefix(gone.URL, "http://")
	filerSource := &FilerSource{}
	if err := filerSource.DoInitialize(address, address, "/", true); err != nil {
		t.Fatal(err)
	}
	_, _, _, err := filerSource.ReadPart("5617,01abc", 0)
	if !errors.Is(err, util_http.ErrNotFound) || errors.Is(err, ErrVolumeNotFound) || errors.Is(err, ErrChunkNotFound) {
		t.Fatalf("a not-local-only proxied 404 must remain ambiguous: %v", err)
	}
}

func TestReadPartViaFilerProxySendsBasicAuth(t *testing.T) {
	check := security.NewBasicAuth("admin", "secret")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !check.Allows(r) {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.URL.Query().Get(util_http.ProxyChunkIdParam) != "3,01637037d6" {
			t.Errorf("unexpected request %s", r.URL)
		}
		w.Write([]byte("chunk"))
	}))
	defer server.Close()
	address := strings.TrimPrefix(server.URL, "http://")

	filerSource := &FilerSource{}
	if err := filerSource.DoInitialize(address, address, "/", true); err != nil {
		t.Fatalf("DoInitialize: %v", err)
	}
	noJwt := func(bool) security.EncodedJwt { return "" }
	filerSource.SetFilerJwtProvider(util_http.WithFilerBasicAuth(noJwt, security.FilerBasicAuth("admin", "secret")))

	_, _, resp, err := filerSource.ReadPart("3,01637037d6", 0)
	if err != nil {
		t.Fatalf("ReadPart: %v", err)
	}
	defer resp.Body.Close()
	if data, _ := io.ReadAll(resp.Body); string(data) != "chunk" {
		t.Fatalf("got %q", data)
	}
}
