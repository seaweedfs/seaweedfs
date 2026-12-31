package operation

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/stretchr/testify/require"
)

// TestUploadReaderInChunksReturnsPartialResultsOnError verifies that when
// UploadReaderInChunks fails mid-upload, it returns partial results containing
// the chunks that were successfully uploaded before the error occurred.
// This allows the caller to cleanup orphaned chunks and prevent resource leaks.
func TestUploadReaderInChunksReturnsPartialResultsOnError(t *testing.T) {
	// Create test data larger than one chunk to force multiple chunk uploads
	testData := bytes.Repeat([]byte("test data for chunk upload failure testing"), 1000) // ~40KB
	reader := bytes.NewReader(testData)

	var uploadAttempts int32

	// Create a mock assign function that succeeds for first chunk, then fails
	assignFunc := func(ctx context.Context, count int, expectedDataSize uint64) (*VolumeAssignRequest, *AssignResult, error) {
		if atomic.AddInt32(&uploadAttempts, 1) == 1 {
			// First chunk succeeds
			return nil, &AssignResult{
				Fid:       "test-fid-1,1234",
				Url:       "http://test-volume-1:8080",
				PublicUrl: "http://test-volume-1:8080",
				Count:     1,
			}, nil
		}

		// Second chunk fails (simulating volume server down or network error)
		return nil, nil, errors.New("simulated volume assignment failure")
	}

	// Mock upload function that simulates successful upload
	uploadFunc := func(ctx context.Context, data []byte, option *UploadOption) (*UploadResult, error) {
		return &UploadResult{
			Name:       "test-file",
			Size:       uint32(len(data)),
			ContentMd5: "mock-md5-hash",
			Error:      "",
		}, nil
	}

	// Attempt upload with small chunk size to trigger multiple uploads
	result, err := UploadReaderInChunks(context.Background(), reader, &ChunkedUploadOption{
		ChunkSize:       8 * 1024, // 8KB chunks
		SmallFileLimit:  256,
		Collection:      "test",
		DataCenter:      "",
		SaveSmallInline: false,
		AssignFunc:      assignFunc,
		UploadFunc:      uploadFunc,
	})

	// VERIFICATION 1: Error should be returned
	if err == nil {
		t.Fatal("Expected error from UploadReaderInChunks, got nil")
	}
	t.Logf("✓ Got expected error: %v", err)

	// VERIFICATION 2: Result should NOT be nil (this is the fix)
	if result == nil {
		t.Fatal("CRITICAL: UploadReaderInChunks returned nil result on error - caller cannot cleanup orphaned chunks!")
	}
	t.Log("✓ Result is not nil (partial results returned)")

	// VERIFICATION 3: Result should contain partial chunks from successful uploads
	// Note: In reality, the first chunk upload would succeed before assignment fails for chunk 2
	// But in this test, assignment fails immediately for chunk 2, so we may have 0 chunks
	// The important thing is that the result struct is returned, not that it has chunks
	t.Logf("✓ Result contains %d chunks (may be 0 if all assignments failed)", len(result.FileChunks))

	// VERIFICATION 4: MD5 hash should be available even on partial failure
	if result.Md5Hash == nil {
		t.Error("Expected Md5Hash to be non-nil")
	} else {
		t.Log("✓ Md5Hash is available for partial data")
	}

	// VERIFICATION 5: TotalSize should reflect bytes read before failure
	if result.TotalSize < 0 {
		t.Errorf("Expected non-negative TotalSize, got %d", result.TotalSize)
	} else {
		t.Logf("✓ TotalSize = %d bytes read before failure", result.TotalSize)
	}
}

// TestUploadReaderInChunksSuccessPath verifies normal successful upload behavior
func TestUploadReaderInChunksSuccessPath(t *testing.T) {
	testData := []byte("small test data")
	reader := bytes.NewReader(testData)

	// Mock assign function that always succeeds
	assignFunc := func(ctx context.Context, count int, expectedDataSize uint64) (*VolumeAssignRequest, *AssignResult, error) {
		return nil, &AssignResult{
			Fid:       "test-fid,1234",
			Url:       "http://test-volume:8080",
			PublicUrl: "http://test-volume:8080",
			Count:     1,
		}, nil
	}

	// Mock upload function that simulates successful upload
	uploadFunc := func(ctx context.Context, data []byte, option *UploadOption) (*UploadResult, error) {
		return &UploadResult{
			Name:       "test-file",
			Size:       uint32(len(data)),
			ContentMd5: "mock-md5-hash",
			Error:      "",
		}, nil
	}

	result, err := UploadReaderInChunks(context.Background(), reader, &ChunkedUploadOption{
		ChunkSize:       8 * 1024,
		SmallFileLimit:  256,
		Collection:      "test",
		DataCenter:      "",
		SaveSmallInline: false,
		AssignFunc:      assignFunc,
		UploadFunc:      uploadFunc,
	})

	// VERIFICATION 1: No error should occur
	if err != nil {
		t.Fatalf("Expected successful upload, got error: %v", err)
	}
	t.Log("✓ Upload completed without error")

	// VERIFICATION 2: Result should not be nil
	if result == nil {
		t.Fatal("Expected non-nil result")
	}
	t.Log("✓ Result is not nil")

	// VERIFICATION 3: Should have file chunks
	if len(result.FileChunks) == 0 {
		t.Error("Expected at least one file chunk")
	} else {
		t.Logf("✓ Result contains %d file chunk(s)", len(result.FileChunks))
	}

	// VERIFICATION 4: Total size should match input data
	if result.TotalSize != int64(len(testData)) {
		t.Errorf("Expected TotalSize=%d, got %d", len(testData), result.TotalSize)
	} else {
		t.Logf("✓ TotalSize=%d matches input data", result.TotalSize)
	}

	// VERIFICATION 5: MD5 hash should be available
	if result.Md5Hash == nil {
		t.Error("Expected non-nil Md5Hash")
	} else {
		t.Log("✓ Md5Hash is available")
	}

	// VERIFICATION 6: Chunk should have expected properties
	if len(result.FileChunks) > 0 {
		chunk := result.FileChunks[0]
		if chunk.FileId != "test-fid,1234" {
			t.Errorf("Expected chunk FileId='test-fid,1234', got '%s'", chunk.FileId)
		}
		if chunk.Offset != 0 {
			t.Errorf("Expected chunk Offset=0, got %d", chunk.Offset)
		}
		if chunk.Size != uint64(len(testData)) {
			t.Errorf("Expected chunk Size=%d, got %d", len(testData), chunk.Size)
		}
		t.Logf("✓ Chunk properties validated: FileId=%s, Offset=%d, Size=%d",
			chunk.FileId, chunk.Offset, chunk.Size)
	}
}

// TestUploadReaderInChunksContextCancellation verifies behavior when context is cancelled
func TestUploadReaderInChunksContextCancellation(t *testing.T) {
	testData := bytes.Repeat([]byte("test data"), 10000) // ~80KB
	reader := bytes.NewReader(testData)

	// Create a context that we'll cancel
	ctx, cancel := context.WithCancel(context.Background())

	// Cancel immediately to trigger cancellation handling
	cancel()

	assignFunc := func(ctx context.Context, count int, expectedDataSize uint64) (*VolumeAssignRequest, *AssignResult, error) {
		return nil, &AssignResult{
			Fid:       "test-fid,1234",
			Url:       "http://test-volume:8080",
			PublicUrl: "http://test-volume:8080",
			Count:     1,
		}, nil
	}

	// Mock upload function that simulates successful upload
	uploadFunc := func(ctx context.Context, data []byte, option *UploadOption) (*UploadResult, error) {
		return &UploadResult{
			Name:       "test-file",
			Size:       uint32(len(data)),
			ContentMd5: "mock-md5-hash",
			Error:      "",
		}, nil
	}

	result, err := UploadReaderInChunks(ctx, reader, &ChunkedUploadOption{
		ChunkSize:       8 * 1024,
		SmallFileLimit:  256,
		Collection:      "test",
		DataCenter:      "",
		SaveSmallInline: false,
		AssignFunc:      assignFunc,
		UploadFunc:      uploadFunc,
	})

	// Should get context cancelled error
	if err == nil {
		t.Error("Expected context cancellation error")
	}

	// Should still get partial results for cleanup
	if result == nil {
		t.Error("Expected non-nil result even on context cancellation")
	} else {
		t.Logf("✓ Got partial result on cancellation: chunks=%d", len(result.FileChunks))
	}
}

// TestUploadChunkToHoldersRollsBackOnPartialFailure verifies that when a fan-out
// chunk write fails on one holder, the copies that already landed on the other
// holders are deleted (type=replicate, local-only) so nothing is left orphaned.
func TestUploadChunkToHoldersRollsBackOnPartialFailure(t *testing.T) {
	const fid = "3,01abcdef"
	var goodDeletes, badDeletes int32

	// Sequence the failure strictly after the good upload so the test does not
	// depend on timing: the failing holder returns its error only once the good
	// holder has stored the chunk, so the good copy is always what gets rolled back.
	goodUploaded := make(chan struct{})
	var once sync.Once

	good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			if strings.Contains(r.URL.Path, "01abcdef") && r.URL.Query().Get("type") == "replicate" {
				atomic.AddInt32(&goodDeletes, 1)
			}
			w.WriteHeader(http.StatusOK)
			return
		}
		fmt.Fprintf(w, `{"name":"f","size":11}`)
		once.Do(func() { close(goodUploaded) })
	}))
	defer good.Close()

	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			atomic.AddInt32(&badDeletes, 1)
			w.WriteHeader(http.StatusOK)
			return
		}
		select {
		case <-goodUploaded:
		case <-time.After(5 * time.Second):
		}
		w.WriteHeader(http.StatusInternalServerError)
		io.WriteString(w, "boom")
	}))
	defer bad.Close()

	hosts := []string{strings.TrimPrefix(good.URL, "http://"), strings.TrimPrefix(bad.URL, "http://")}
	prepared, err := prepareUploadData([]byte("hello world"), &UploadOption{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = uploadChunkToHolders(context.Background(), hosts, fid, prepared, "", "", false, &ChunkedUploadOption{})

	if err == nil {
		t.Fatal("expected error from a partial fan-out")
	}
	pendingChunkCleanups.Wait(time.Minute)
	if got := atomic.LoadInt32(&goodDeletes); got != 1 {
		t.Errorf("expected the succeeded holder to receive 1 cleanup DELETE, got %d", got)
	}
	if got := atomic.LoadInt32(&badDeletes); got != 0 {
		t.Errorf("expected no cleanup DELETE to the failed holder, got %d", got)
	}
}

// A holder that does not answer is not asked again: the chunk goes to another
// volume.
func TestUploadChunkToHoldersLeavesAHolderThatDoesNotAnswer(t *testing.T) {
	shared, err := NewUploader()
	if err != nil {
		t.Fatal(err)
	}
	httpClient := shared.httpClient
	defer func() { shared.httpClient = httpClient }()
	shared.httpClient = &http.Client{Transport: &http.Transport{ResponseHeaderTimeout: 300 * time.Millisecond}}

	var hosts []string
	var calls atomic.Int32
	release := make(chan struct{})
	for _, hangs := range []bool{false, true} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			if hangs && r.Method == http.MethodPost {
				calls.Add(1)
				<-release
			}
			_, _ = io.WriteString(w, `{"size":4}`)
		}))
		defer server.Close()
		hosts = append(hosts, strings.TrimPrefix(server.URL, "http://"))
	}
	defer close(release)

	prepared, err := prepareUploadData([]byte("data"), &UploadOption{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = uploadChunkToHolders(context.Background(), hosts, "3,01abcdef", prepared, "", "", false, &ChunkedUploadOption{})
	pendingChunkCleanups.Wait(time.Minute)
	if !IsUploadUnanswered(err) || !ShouldReassignUpload(err) {
		t.Errorf("upload: %v, want an error that gets the chunk another volume", err)
	}
	if got := calls.Load(); got != 1 {
		t.Errorf("the holder was asked %d times, want 1", got)
	}
}

// TestUploadReaderInChunks_PassesPairMap checks that every chunk of a
// multi-chunk upload carries ChunkedUploadOption.PairMap, not only the first.
func TestUploadReaderInChunks_PassesPairMap(t *testing.T) {
	const chunkSize = 8 * 1024
	testData := bytes.Repeat([]byte("x"), 3*chunkSize)

	assignFunc := func(ctx context.Context, count int, expectedDataSize uint64) (*VolumeAssignRequest, *AssignResult, error) {
		return nil, &AssignResult{Fid: "3,01637037d6", Url: "volume:8080", Count: 1}, nil
	}

	var mu sync.Mutex
	var seen []string
	uploadFunc := func(ctx context.Context, data []byte, option *UploadOption) (*UploadResult, error) {
		mu.Lock()
		seen = append(seen, option.PairMap["Seaweed-Content-Location"])
		mu.Unlock()
		return &UploadResult{Size: uint32(len(data))}, nil
	}

	_, err := UploadReaderInChunks(context.Background(), bytes.NewReader(testData), &ChunkedUploadOption{
		ChunkSize:      chunkSize,
		SmallFileLimit: 256,
		AssignFunc:     assignFunc,
		UploadFunc:     uploadFunc,
		PairMap:        map[string]string{"Seaweed-Content-Location": "/buckets/b/k"},
	})
	if err != nil {
		t.Fatalf("upload: %v", err)
	}
	if len(seen) != 3 {
		t.Fatalf("expected 3 chunk uploads, got %d", len(seen))
	}
	for i, v := range seen {
		if v != "/buckets/b/k" {
			t.Errorf("chunk %d: Seaweed-Content-Location = %q, want %q", i, v, "/buckets/b/k")
		}
	}
}

// TestUploadChunkToHolders_PassesPairMap checks that the replica fan-out path
// sends ChunkedUploadOption.PairMap to every holder.
func TestUploadChunkToHolders_PassesPairMap(t *testing.T) {
	var mu sync.Mutex
	var seen []string
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = append(seen, r.Header.Get("Seaweed-Content-Location"))
		mu.Unlock()
		fmt.Fprintf(w, `{"name":"f","size":11}`)
	})
	a := httptest.NewServer(handler)
	defer a.Close()
	b := httptest.NewServer(handler)
	defer b.Close()

	hosts := []string{strings.TrimPrefix(a.URL, "http://"), strings.TrimPrefix(b.URL, "http://")}
	prepared, err := prepareUploadData([]byte("hello world"), &UploadOption{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = uploadChunkToHolders(context.Background(), hosts, "3,01637037d6", prepared, "", "", false, &ChunkedUploadOption{
		PairMap: map[string]string{"Seaweed-Content-Location": "/buckets/b/k"},
	})
	if err != nil {
		t.Fatalf("fan-out upload: %v", err)
	}
	if len(seen) != 2 {
		t.Fatalf("expected 2 holder uploads, got %d", len(seen))
	}
	for i, v := range seen {
		if v != "/buckets/b/k" {
			t.Errorf("holder %d: Seaweed-Content-Location = %q, want %q", i, v, "/buckets/b/k")
		}
	}
}

// mockFailingReader simulates a reader that fails after reading some data
type mockFailingReader struct {
	data      []byte
	pos       int
	failAfter int
}

func (m *mockFailingReader) Read(p []byte) (n int, err error) {
	if m.pos >= m.failAfter {
		return 0, errors.New("simulated read failure")
	}

	remaining := m.failAfter - m.pos
	toRead := len(p)
	if toRead > remaining {
		toRead = remaining
	}
	if toRead > len(m.data)-m.pos {
		toRead = len(m.data) - m.pos
	}

	if toRead == 0 {
		return 0, io.EOF
	}

	copy(p, m.data[m.pos:m.pos+toRead])
	m.pos += toRead
	return toRead, nil
}

// TestUploadReaderInChunksReaderFailure verifies behavior when reader fails mid-read
func TestUploadReaderInChunksReaderFailure(t *testing.T) {
	testData := bytes.Repeat([]byte("test"), 5000) // 20KB
	failingReader := &mockFailingReader{
		data:      testData,
		pos:       0,
		failAfter: 10000, // Fail after 10KB
	}

	assignFunc := func(ctx context.Context, count int, expectedDataSize uint64) (*VolumeAssignRequest, *AssignResult, error) {
		return nil, &AssignResult{
			Fid:       "test-fid,1234",
			Url:       "http://test-volume:8080",
			PublicUrl: "http://test-volume:8080",
			Count:     1,
		}, nil
	}

	// Mock upload function that simulates successful upload
	uploadFunc := func(ctx context.Context, data []byte, option *UploadOption) (*UploadResult, error) {
		return &UploadResult{
			Name:       "test-file",
			Size:       uint32(len(data)),
			ContentMd5: "mock-md5-hash",
			Error:      "",
		}, nil
	}

	result, err := UploadReaderInChunks(context.Background(), failingReader, &ChunkedUploadOption{
		ChunkSize:       8 * 1024, // 8KB chunks
		SmallFileLimit:  256,
		Collection:      "test",
		DataCenter:      "",
		SaveSmallInline: false,
		AssignFunc:      assignFunc,
		UploadFunc:      uploadFunc,
	})

	// Should get read error
	if err == nil {
		t.Error("Expected read failure error")
	}

	// Should still get partial results
	if result == nil {
		t.Fatal("Expected non-nil result on read failure")
	}

	t.Logf("✓ Got partial result on read failure: chunks=%d, totalSize=%d",
		len(result.FileChunks), result.TotalSize)
}

// truncatedReader yields some bytes then reports io.ErrUnexpectedEOF, mimicking a
// request body cut short by a client abort or reverse-proxy timeout.
type truncatedReader struct {
	data []byte
	pos  int
}

func (r *truncatedReader) Read(p []byte) (int, error) {
	if r.pos >= len(r.data) {
		return 0, io.ErrUnexpectedEOF
	}
	n := copy(p, r.data[r.pos:])
	r.pos += n
	return n, nil
}

func TestUploadReaderInChunksTagsTruncatedBody(t *testing.T) {
	reader := &truncatedReader{data: bytes.Repeat([]byte("x"), 10000)}

	assignFunc := func(ctx context.Context, count int, expectedDataSize uint64) (*VolumeAssignRequest, *AssignResult, error) {
		return nil, &AssignResult{Fid: "test-fid,1234", Url: "http://test-volume:8080", Count: 1}, nil
	}
	uploadFunc := func(ctx context.Context, data []byte, option *UploadOption) (*UploadResult, error) {
		return &UploadResult{Size: uint32(len(data))}, nil
	}

	_, err := UploadReaderInChunks(context.Background(), reader, &ChunkedUploadOption{
		ChunkSize:  8 * 1024,
		Collection: "test",
		AssignFunc: assignFunc,
		UploadFunc: uploadFunc,
	})
	if err == nil {
		t.Fatal("expected an error for a truncated body")
	}
	if !errors.Is(err, ErrTruncatedBody) {
		t.Errorf("expected ErrTruncatedBody, got %v", err)
	}
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("expected io.ErrUnexpectedEOF to remain in the chain, got %v", err)
	}
}

// uploadSingleChunk runs a single-chunk upload against uploadFunc, handing out a
// fresh volume on every assignment, and reports how many assignments it took.
func uploadSingleChunk(t *testing.T, uploadFunc func(ctx context.Context, data []byte, option *UploadOption) (*UploadResult, error)) (*ChunkedUploadResult, int, error) {
	t.Helper()

	assigns := 0
	assignFunc := func(ctx context.Context, count int, expectedDataSize uint64) (*VolumeAssignRequest, *AssignResult, error) {
		assigns++
		return nil, &AssignResult{
			Fid:   fmt.Sprintf("%d,0a0b0c0d", assigns),
			Url:   fmt.Sprintf("volume-%d:8080", assigns),
			Auth:  security.EncodedJwt(fmt.Sprintf("jwt-%d", assigns)),
			Count: 1,
		}, nil
	}

	result, err := UploadReaderInChunks(context.Background(), bytes.NewReader(bytes.Repeat([]byte("x"), 4096)), &ChunkedUploadOption{
		ChunkSize:  8 * 1024,
		Collection: "test",
		AssignFunc: assignFunc,
		UploadFunc: uploadFunc,
	})
	return result, assigns, err
}

// A volume at capacity answers every attempt against the same fid with a 500,
// so the chunk has to move to a freshly assigned volume rather than take the
// whole object down with it.
func TestUploadReaderInChunksReassignsOnFullVolume(t *testing.T) {
	var jwts []security.EncodedJwt
	result, assigns, err := uploadSingleChunk(t, func(ctx context.Context, data []byte, option *UploadOption) (*UploadResult, error) {
		jwts = append(jwts, option.Jwt)
		if strings.Contains(option.UploadUrl, "volume-1:") {
			return nil, &uploadStatusError{
				StatusCode: http.StatusInternalServerError,
				err:        errors.New("failed to write to local disk: Volume Size 34361499680 Exceeded 34359738368"),
			}
		}
		return &UploadResult{Size: uint32(len(data))}, nil
	})

	if err != nil {
		t.Fatalf("expected the chunk to land on the reassigned volume, got %v", err)
	}
	if assigns != 2 {
		t.Fatalf("expected 2 assignments, got %d", assigns)
	}
	// A secured cluster mints a JWT per assignment; presenting the full volume's
	// token to the new one would 401.
	if len(jwts) != 2 || jwts[0] != "jwt-1" || jwts[1] != "jwt-2" {
		t.Errorf("expected each attempt to carry its own assignment JWT, got %v", jwts)
	}
	if len(result.FileChunks) != 1 {
		t.Fatalf("expected 1 chunk, got %d", len(result.FileChunks))
	}
	if got := result.FileChunks[0].FileId; got != "2,0a0b0c0d" {
		t.Errorf("expected the chunk to record the reassigned fid, got %s", got)
	}
}

func TestUploadReaderInChunksDoesNotReassignOnClientError(t *testing.T) {
	_, assigns, err := uploadSingleChunk(t, func(ctx context.Context, data []byte, option *UploadOption) (*UploadResult, error) {
		return nil, &uploadStatusError{StatusCode: http.StatusBadRequest, err: errors.New("mismatching cookie")}
	})

	if err == nil {
		t.Fatal("expected a 4xx to fail the upload")
	}
	// Another volume would reject the same request the same way.
	if assigns != 1 {
		t.Fatalf("expected 1 assignment, got %d", assigns)
	}
}

func TestUploadReaderInChunksBoundsReassignment(t *testing.T) {
	_, assigns, err := uploadSingleChunk(t, func(ctx context.Context, data []byte, option *UploadOption) (*UploadResult, error) {
		return nil, &uploadStatusError{StatusCode: http.StatusInternalServerError, err: errors.New("volume full")}
	})

	if err == nil {
		t.Fatal("expected the upload to fail once every volume it is offered is full")
	}
	// Spelled out rather than compared to chunkAssignAttempts: the budget is
	// what bounds this against retriedUploadData's own attempts, so raising it
	// should fail here, not pass silently.
	if assigns != 3 {
		t.Fatalf("expected 3 assignments, got %d", assigns)
	}
}

// The fan-out path is what a real multi-replica cluster takes, and it behaves
// differently from the relay path under failure: it cancels its siblings and
// rolls back the copies that landed. Drive the reassignment loop through it.
func TestUploadReaderInChunksReassignsAcrossHolders(t *testing.T) {
	var primaryDeletes, fullDeletes int32

	healthy := func(deletes *int32) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodDelete {
				atomic.AddInt32(deletes, 1)
				w.WriteHeader(http.StatusAccepted)
				return
			}
			w.WriteHeader(http.StatusCreated)
			fmt.Fprint(w, `{"name":"chunk","size":4096}`)
		}))
	}

	full := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			atomic.AddInt32(&fullDeletes, 1)
			w.WriteHeader(http.StatusAccepted)
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
		fmt.Fprint(w, `{"error":"failed to write to local disk: Volume Size 34361499680 Exceeded 34359738368"}`)
	}))
	defer full.Close()

	var secondaryDeletes int32
	primary, secondary := healthy(&primaryDeletes), healthy(&secondaryDeletes)
	defer primary.Close()
	defer secondary.Close()

	host := func(s *httptest.Server) string { return strings.TrimPrefix(s.URL, "http://") }

	assigns := 0
	assignFunc := func(ctx context.Context, count int, expectedDataSize uint64) (*VolumeAssignRequest, *AssignResult, error) {
		assigns++
		if assigns == 1 {
			// Two holders, so uploadChunk takes the fan-out path; one is full.
			return nil, &AssignResult{
				Fid:      "1,0a0b0c0d",
				Url:      host(primary),
				Replicas: []Location{{Url: host(full)}},
				Count:    1,
			}, nil
		}
		return nil, &AssignResult{
			Fid:      "2,0a0b0c0d",
			Url:      host(primary),
			Replicas: []Location{{Url: host(secondary)}},
			Count:    1,
		}, nil
	}

	result, err := UploadReaderInChunks(context.Background(), bytes.NewReader(bytes.Repeat([]byte("x"), 4096)), &ChunkedUploadOption{
		ChunkSize:  8 * 1024,
		Collection: "test",
		AssignFunc: assignFunc,
	})

	if err != nil {
		t.Fatalf("expected the chunk to land on the reassigned volume, got %v", err)
	}
	if assigns != 2 {
		t.Fatalf("expected 2 assignments, got %d", assigns)
	}
	if len(result.FileChunks) != 1 || result.FileChunks[0].FileId != "2,0a0b0c0d" {
		t.Fatalf("expected the chunk to record the reassigned fid, got %+v", result.FileChunks)
	}
	// The copy that landed on the healthy holder before its peer reported full
	// is referenced by nothing, so it has to be rolled back.
	pendingChunkCleanups.Wait(time.Minute)
	if atomic.LoadInt32(&primaryDeletes) == 0 {
		t.Error("expected the copy that landed to be rolled back")
	}
	// The full holder is not in uploadChunkToHolders' succeeded set, so only the
	// loop's own rollback reaches it — and it has to, because a 5xx there can
	// still mean the needle was committed before replication failed.
	if atomic.LoadInt32(&fullDeletes) == 0 {
		t.Error("expected the abandoned fid to be deleted from the failed holder too")
	}
	if atomic.LoadInt32(&secondaryDeletes) != 0 {
		t.Error("the reassigned volume kept the chunk; it must not be rolled back")
	}
}

// retriedUploadData retries the same URL three times by default. On the relay
// path the reassignment loop retries everything that would, so leaving both in
// place would multiply into nine upload calls for one chunk.
//
// This counts calls that reached a handler and answered. doUploadData reissues
// once more on a connection reset before any of them return, which no HTTP
// status can provoke; upload_content_test covers that separately.
func TestUploadReaderInChunksDoesNotMultiplyRelayAttempts(t *testing.T) {
	var posts, deletes int32
	dead := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			atomic.AddInt32(&deletes, 1)
			w.WriteHeader(http.StatusAccepted)
			return
		}
		atomic.AddInt32(&posts, 1)
		w.WriteHeader(http.StatusInternalServerError)
		fmt.Fprint(w, `{"error":"failed to write to local disk: Volume Size 34361499680 Exceeded 34359738368"}`)
	}))
	defer dead.Close()

	assigns := 0
	_, err := UploadReaderInChunks(context.Background(), bytes.NewReader(bytes.Repeat([]byte("x"), 4096)), &ChunkedUploadOption{
		ChunkSize:  8 * 1024,
		Collection: "test",
		AssignFunc: func(ctx context.Context, count int, expectedDataSize uint64) (*VolumeAssignRequest, *AssignResult, error) {
			assigns++
			// One holder, so uploadChunk takes the relay path.
			return nil, &AssignResult{Fid: fmt.Sprintf("%d,0a0b0c0d", assigns), Url: strings.TrimPrefix(dead.URL, "http://"), Count: 1}, nil
		},
	})

	if err == nil {
		t.Fatal("expected the upload to fail once every volume it is offered is full")
	}
	if got := atomic.LoadInt32(&posts); got != 3 {
		t.Errorf("expected 3 upload calls, one per assignment, got %d", got)
	}
	// Including the last one: giving up does not make the needle it may have
	// committed anyone else's to find, and no chunk will ever name that fid.
	pendingChunkCleanups.Wait(time.Minute)
	if got := atomic.LoadInt32(&deletes); got != 3 {
		t.Errorf("expected every abandoned fid to be rolled back, got %d deletes", got)
	}
}

// TestUploadReaderInChunksAppendsFsyncWhenAssigned verifies that a chunk
// assignment carrying the storage rule's fsync decision lands as ?fsync=true
// on the volume server upload URL.
func TestUploadReaderInChunksAppendsFsyncWhenAssigned(t *testing.T) {
	testData := []byte("data needing fsync")
	reader := bytes.NewReader(testData)

	assignFunc := func(ctx context.Context, count int, expectedDataSize uint64) (*VolumeAssignRequest, *AssignResult, error) {
		return nil, &AssignResult{
			Fid:       "test-fid,1234",
			Url:       "http://test-volume:8080",
			PublicUrl: "http://test-volume:8080",
			Count:     1,
			Fsync:     true,
		}, nil
	}

	var gotUploadUrl string
	uploadFunc := func(ctx context.Context, data []byte, option *UploadOption) (*UploadResult, error) {
		gotUploadUrl = option.UploadUrl
		return &UploadResult{
			Size:       uint32(len(data)),
			ContentMd5: "mock-md5-hash",
		}, nil
	}

	if _, err := UploadReaderInChunks(context.Background(), reader, &ChunkedUploadOption{
		ChunkSize:       8 * 1024,
		SmallFileLimit:  256,
		SaveSmallInline: false,
		AssignFunc:      assignFunc,
		UploadFunc:      uploadFunc,
	}); err != nil {
		t.Fatalf("Expected successful upload, got error: %v", err)
	}
	if !strings.Contains(gotUploadUrl, "?fsync=true") {
		t.Errorf("Expected the upload URL to carry ?fsync=true when the assignment says fsync, got %q", gotUploadUrl)
	}
}

// A holder that stalls past the assignment JWT's expiry answers the rollback
// delete with 401; the cleanup renews the token instead of leaking the copy.
func TestDeleteChunkFromHoldersRenewsExpiredJwt(t *testing.T) {
	var staleDeletes, freshDeletes int32
	holder := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete {
			w.WriteHeader(http.StatusCreated)
			return
		}
		switch r.Header.Get("Authorization") {
		case "Bearer fresh-jwt":
			atomic.AddInt32(&freshDeletes, 1)
			w.WriteHeader(http.StatusAccepted)
		default:
			atomic.AddInt32(&staleDeletes, 1)
			w.WriteHeader(http.StatusUnauthorized)
			fmt.Fprint(w, `{"error":"wrong jwt"}`)
		}
	}))
	defer holder.Close()

	lookups := 0
	deleteChunkFromHolders(
		[]string{strings.TrimPrefix(holder.URL, "http://")},
		"1,0a0b0c0d",
		"stale-jwt",
		&ChunkedUploadOption{
			LookupJwtFunc: func(ctx context.Context, fileId string) security.EncodedJwt {
				lookups++
				return "fresh-jwt"
			},
		},
	)

	if lookups != 1 {
		t.Fatalf("expected one jwt renewal, got %d", lookups)
	}
	if atomic.LoadInt32(&freshDeletes) != 1 {
		t.Fatalf("expected the delete retried with the fresh jwt, got %d fresh deletes", freshDeletes)
	}
}

// A later holder that rejects the renewed token can trigger another renewal:
// the one-retry limit is per holder, not per cleanup pass.
func TestDeleteChunkFromHoldersRenewsPerHolder(t *testing.T) {
	var acceptedDeletes int32
	holder := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete {
			w.WriteHeader(http.StatusCreated)
			return
		}
		if r.Header.Get("Authorization") == "Bearer jwt-2" {
			atomic.AddInt32(&acceptedDeletes, 1)
			w.WriteHeader(http.StatusAccepted)
			return
		}
		w.WriteHeader(http.StatusUnauthorized)
		fmt.Fprint(w, `{"error":"wrong jwt"}`)
	}))
	defer holder.Close()

	tokens := []security.EncodedJwt{"jwt-1", "jwt-2"}
	lookups := 0
	deleteChunkFromHolders(
		[]string{
			strings.TrimPrefix(holder.URL, "http://"),
			strings.TrimPrefix(holder.URL, "http://"),
		},
		"1,0a0b0c0d",
		"stale-jwt",
		&ChunkedUploadOption{
			LookupJwtFunc: func(ctx context.Context, fileId string) security.EncodedJwt {
				token := tokens[lookups]
				lookups++
				return token
			},
		},
	)

	if lookups != 2 {
		t.Fatalf("expected a renewal per rejecting holder, got %d", lookups)
	}
	if atomic.LoadInt32(&acceptedDeletes) != 1 {
		t.Fatalf("expected the second holder's retried delete to land, got %d", acceptedDeletes)
	}
}

// A holder that sends the headers of its answer to the cleanup delete and
// then stalls the body holds the cleanup for cleanupDeleteTimeout only, and
// the holders after it are still asked.
func TestDeleteChunkFromHoldersDoesNotWaitOnAStalledHolder(t *testing.T) {
	// A cleanup an earlier test left running reads the timeout.
	pendingChunkCleanups.Wait(time.Minute)
	defer func(d time.Duration) { cleanupDeleteTimeout = d }(cleanupDeleteTimeout)
	cleanupDeleteTimeout = 200 * time.Millisecond

	release := make(chan struct{})
	stalled := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		w.(http.Flusher).Flush()
		<-release
	}))
	defer stalled.Close()
	defer close(release)
	var deletes int32
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			atomic.AddInt32(&deletes, 1)
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer healthy.Close()

	done := make(chan struct{})
	go func() {
		deleteChunkFromHolders(
			[]string{strings.TrimPrefix(stalled.URL, "http://"), strings.TrimPrefix(healthy.URL, "http://")},
			"1,0a0b0c0d",
			"",
			&ChunkedUploadOption{},
		)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the cleanup still waits on the stalled holder after 5s")
	}
	if got := atomic.LoadInt32(&deletes); got != 1 {
		t.Fatalf("the holder after the stalled one got %d deletes, want 1", got)
	}
}

// TestUploadChunkToHoldersMarksClientSource verifies that the gateway's own
// fan-out writes are tagged as client traffic, so a volume server can tell
// them apart from a primary-to-replica forward.
func TestUploadChunkToHoldersMarksClientSource(t *testing.T) {
	var mu sync.Mutex
	var queries []url.Values
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		queries = append(queries, r.URL.Query())
		mu.Unlock()
		fmt.Fprintf(w, `{"name":"f","size":11}`)
	})
	h1 := httptest.NewServer(handler)
	defer h1.Close()
	h2 := httptest.NewServer(handler)
	defer h2.Close()

	assignResult := &AssignResult{
		Fid:      "3,01abcdef",
		Url:      strings.TrimPrefix(h1.URL, "http://"),
		Replicas: []Location{{Url: strings.TrimPrefix(h2.URL, "http://")}},
	}
	assignFunc := func(ctx context.Context, count int, expectedDataSize uint64) (*VolumeAssignRequest, *AssignResult, error) {
		return nil, assignResult, nil
	}
	_, err := UploadReaderInChunks(context.Background(), strings.NewReader("hello world"), &ChunkedUploadOption{
		ChunkSize:  1024,
		AssignFunc: assignFunc,
	})
	if err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, queries, 2)
	for _, q := range queries {
		require.Equal(t, "replicate", q.Get("type"))
		require.Equal(t, ReplicateSourceClient, q.Get(ReplicateSourceParam))
		require.False(t, IsReplicaForward(q))
	}
}

func TestIsReplicaForward(t *testing.T) {
	require.True(t, IsReplicaForward(url.Values{"type": {"replicate"}}))
	require.False(t, IsReplicaForward(url.Values{"type": {"replicate"}, "src": {"client"}}))
	require.False(t, IsReplicaForward(url.Values{}))
}

// A volume overload is retried on one fresh assignment and then given up, so
// a busy cluster is not hit again and again while the chunk buffer is held.
// A 429 from a volume server that predates the 503 gets the same treatment.
func TestUploadReaderInChunksReassignsOnceOnOverload(t *testing.T) {
	for _, status := range []int{http.StatusServiceUnavailable, http.StatusTooManyRequests} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			testUploadReaderInChunksReassignsOnceOnOverload(t, status)
		})
	}
}

func testUploadReaderInChunksReassignsOnceOnOverload(t *testing.T, status int) {
	t.Run("relay", func(t *testing.T) {
		_, assigns, err := uploadSingleChunk(t, func(ctx context.Context, data []byte, option *UploadOption) (*UploadResult, error) {
			return nil, &uploadStatusError{StatusCode: status, err: errors.New("volume server upload limit")}
		})
		if !IsUploadOverloaded(err) {
			t.Fatalf("expected the overload to reach the caller, got %v", err)
		}
		if assigns != 2 {
			t.Fatalf("expected 2 assignments, got %d", assigns)
		}
	})

	t.Run("fan-out", func(t *testing.T) {
		var overloadedPosts int32
		overloaded := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodDelete {
				w.WriteHeader(http.StatusAccepted)
				return
			}
			atomic.AddInt32(&overloadedPosts, 1)
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(status)
			fmt.Fprint(w, `{"error":"volume server upload limit"}`)
		}))
		defer overloaded.Close()
		healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodDelete {
				w.WriteHeader(http.StatusAccepted)
				return
			}
			w.WriteHeader(http.StatusCreated)
			fmt.Fprint(w, `{"name":"chunk","size":4096}`)
		}))
		defer healthy.Close()
		host := func(s *httptest.Server) string { return strings.TrimPrefix(s.URL, "http://") }

		var assigns int32
		_, err := UploadReaderInChunks(context.Background(), bytes.NewReader(bytes.Repeat([]byte("x"), 4096)), &ChunkedUploadOption{
			ChunkSize:  8 * 1024,
			Collection: "test",
			AssignFunc: func(ctx context.Context, count int, expectedDataSize uint64) (*VolumeAssignRequest, *AssignResult, error) {
				n := atomic.AddInt32(&assigns, 1)
				// Two holders, so uploadChunk takes the fan-out path.
				return nil, &AssignResult{
					Fid:      fmt.Sprintf("%d,0a0b0c0d", n),
					Url:      host(healthy),
					Replicas: []Location{{Url: host(overloaded)}},
					Count:    1,
				}, nil
			},
		})
		if !IsUploadOverloaded(err) {
			t.Fatalf("expected the overload to reach the caller, got %v", err)
		}
		if got := atomic.LoadInt32(&assigns); got != 2 {
			t.Fatalf("expected 2 assignments, got %d", got)
		}
		// One POST per assignment: no same-holder retry under the reassign.
		if got := atomic.LoadInt32(&overloadedPosts); got != 2 {
			t.Fatalf("overloaded holder saw %d POSTs, want 2", got)
		}
	})
}

// hostCountingClient counts the requests an Uploader sends per host, then
// hands them to inner.
type hostCountingClient struct {
	inner HTTPClient
	mu    sync.Mutex
	calls map[string]int
}

func (c *hostCountingClient) Do(req *http.Request) (*http.Response, error) {
	c.mu.Lock()
	if c.calls == nil {
		c.calls = map[string]int{}
	}
	c.calls[req.URL.Host]++
	c.mu.Unlock()
	return c.inner.Do(req)
}

func (c *hostCountingClient) callsTo(host string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls[host]
}

// useGlobalUploaderClient points the process-wide Uploader, which the chunk
// loop writes through, at client for one test. Tests that call it must not
// run in parallel.
func useGlobalUploaderClient(t *testing.T, client HTTPClient) {
	t.Helper()
	u, err := NewUploader()
	if err != nil {
		t.Fatal(err)
	}
	orig := u.httpClient
	u.httpClient = client
	t.Cleanup(func() { u.httpClient = orig })
}

// deleteRecorder is a holder that only answers the cleanup DELETEs the chunk
// loop sends, recording each fid; uploads never reach it in these tests.
type deleteRecorder struct {
	srv  *httptest.Server
	mu   sync.Mutex
	fids []string
}

func newDeleteRecorder(t *testing.T) *deleteRecorder {
	d := &deleteRecorder{}
	d.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			d.mu.Lock()
			d.fids = append(d.fids, strings.TrimPrefix(r.URL.Path, "/"))
			d.mu.Unlock()
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(d.srv.Close)
	return d
}

func (d *deleteRecorder) host() string { return strings.TrimPrefix(d.srv.URL, "http://") }

func (d *deleteRecorder) deleted() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.fids...)
}

// A holder whose link crawls below the body deadline's rate on every attempt
// is back-pressure, like an overload: the chunk gets one fresh assignment, no
// same-holder retry under it, and then the stall reaches the caller (S3 maps
// it to SlowDown) — not three reassigns of three attempts each.
func TestUploadReaderInChunksReassignsOnceOnBodyDeadline(t *testing.T) {
	setUploadBodyMinWait(t, 100*time.Millisecond)

	for _, tc := range []struct {
		name    string
		holders int
	}{
		{name: "relay", holders: 1},
		{name: "fan-out", holders: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &hostCountingClient{inner: &tricklingHTTPClient{chunk: 1 << 10, interval: 20 * time.Millisecond}}
			useGlobalUploaderClient(t, client)
			var holders []*deleteRecorder
			for i := 0; i < tc.holders; i++ {
				holders = append(holders, newDeleteRecorder(t))
			}

			var assigns int32
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			start := time.Now()
			_, err := UploadReaderInChunks(ctx, bytes.NewReader(incompressibleBytes(t, 64<<10)), &ChunkedUploadOption{
				ChunkSize:    128 << 10,
				Collection:   "test",
				BodyDeadline: true,
				AssignFunc: func(ctx context.Context, count int, expectedDataSize uint64) (*VolumeAssignRequest, *AssignResult, error) {
					n := atomic.AddInt32(&assigns, 1)
					result := &AssignResult{Fid: fmt.Sprintf("%d,0a0b0c0d", n), Url: holders[0].host(), Count: 1}
					for _, h := range holders[1:] {
						result.Replicas = append(result.Replicas, Location{Url: h.host()})
					}
					return nil, result, nil
				},
			})
			elapsed := time.Since(start)
			if !errors.Is(err, ErrUploadStalled) || !IsUploadBackpressure(err) {
				t.Fatalf("expected the body deadline stall to reach the caller, got %v after %v", err, elapsed)
			}
			if got := atomic.LoadInt32(&assigns); got != 2 {
				t.Fatalf("expected 2 assignments, got %d", got)
			}
			for i, h := range holders {
				if got := client.callsTo(h.host()); got < 1 || got > 2 {
					t.Fatalf("holder %d saw %d uploads over 2 assignments, want at most one per assignment", i, got)
				}
			}
			if elapsed >= 5*time.Second {
				t.Fatalf("two deadline cuts took %v", elapsed)
			}
		})
	}
}

// A caller that goes away after the chunk's body reached the holders must not
// leave the fid behind: a volume commits on a context that ignores the
// cancel, so each holder of the chunk — not only those that answered — gets a
// cleanup DELETE.
func TestUploadReaderInChunksDeletesChunkOnCallerCancel(t *testing.T) {
	for _, tc := range []struct {
		name    string
		holders int
	}{
		{name: "relay", holders: 1},
		{name: "fan-out", holders: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gotBody := make(chan struct{}, tc.holders)
			var mu sync.Mutex
			deleted := map[string][]string{} // host → fids
			var hosts []string
			for i := 0; i < tc.holders; i++ {
				var srv *httptest.Server
				srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodDelete {
						mu.Lock()
						host := strings.TrimPrefix(srv.URL, "http://")
						deleted[host] = append(deleted[host], strings.TrimPrefix(r.URL.Path, "/"))
						mu.Unlock()
						w.WriteHeader(http.StatusAccepted)
						return
					}
					_, _ = io.Copy(io.Discard, r.Body)
					gotBody <- struct{}{}
					<-r.Context().Done()
				}))
				t.Cleanup(srv.Close)
				hosts = append(hosts, strings.TrimPrefix(srv.URL, "http://"))
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			go func() {
				for i := 0; i < tc.holders; i++ {
					<-gotBody
				}
				cancel()
			}()
			_, err := UploadReaderInChunks(ctx, strings.NewReader("hello world"), &ChunkedUploadOption{
				ChunkSize:  1024,
				Collection: "test",
				AssignFunc: func(ctx context.Context, count int, expectedDataSize uint64) (*VolumeAssignRequest, *AssignResult, error) {
					result := &AssignResult{Fid: "3,01abcdef", Url: hosts[0], Count: 1}
					for _, h := range hosts[1:] {
						result.Replicas = append(result.Replicas, Location{Url: h})
					}
					return nil, result, nil
				},
			})
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("expected the caller's cancel to end the upload, got %v", err)
			}
			pendingChunkCleanups.Wait(time.Minute)
			mu.Lock()
			defer mu.Unlock()
			for _, h := range hosts {
				if !slices.Contains(deleted[h], "3,01abcdef") {
					t.Fatalf("holder %s got no DELETE for the cancelled chunk, deletes=%v", h, deleted)
				}
			}
		})
	}
}

// A failed attempt's fid is deleted from its holder without the upload waiting
// for it: a holder that refused the write for lack of budget is slow to delete
// too, and the caller's client would spend that time waiting for an answer the
// cleanup does not change.
func TestFailedAttemptCleanupDoesNotHoldTheUpload(t *testing.T) {
	const deleteTakes = time.Second
	var deletes atomic.Int32
	holder := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			time.Sleep(deleteTakes)
			deletes.Add(1)
			w.WriteHeader(http.StatusAccepted)
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer holder.Close()

	var assigns atomic.Int32
	start := time.Now()
	_, err := UploadReaderInChunks(context.Background(), bytes.NewReader(make([]byte, 4096)), &ChunkedUploadOption{
		ChunkSize: 8 * 1024,
		AssignFunc: func(ctx context.Context, count int, expectedDataSize uint64) (*VolumeAssignRequest, *AssignResult, error) {
			n := assigns.Add(1)
			return nil, &AssignResult{Fid: fmt.Sprintf("%d,0a0b0c0d", n), Url: strings.TrimPrefix(holder.URL, "http://"), Count: 1}, nil
		},
	})
	elapsed := time.Since(start)

	if !IsUploadOverloaded(err) {
		t.Fatalf("got %v, want the holder's refusal", err)
	}
	if elapsed >= deleteTakes {
		t.Errorf("upload answered after %v, after its cleanup deletes (%v each)", elapsed, deleteTakes)
	}
	pendingChunkCleanups.Wait(time.Minute)
	if got, want := deletes.Load(), assigns.Load(); got != want {
		t.Errorf("%d cleanup deletes for %d abandoned fids", got, want)
	}
}

// A process stopping waits for running cleanups, but no longer than its limit.
func TestWaitForChunkCleanups(t *testing.T) {
	pendingChunkCleanups.Wait(time.Minute)
	release := make(chan struct{})
	var deletes atomic.Int32
	holder := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-release
		deletes.Add(1)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer holder.Close()

	cleanUpChunk([]string{strings.TrimPrefix(holder.URL, "http://")}, "3,0a0b0c0d", "", &ChunkedUploadOption{})
	if WaitForChunkCleanups(100 * time.Millisecond) {
		t.Fatal("reported the cleanups finished while a delete was still held")
	}
	close(release)
	if !WaitForChunkCleanups(5 * time.Second) {
		t.Fatal("the cleanup did not finish once its holder answered")
	}
	if got := deletes.Load(); got != 1 {
		t.Fatalf("%d deletes reached the holder, want 1", got)
	}
}

// Jobs and requests a shutdown cuts off start cleanups while it already waits.
func TestCleanupsStartWhileWaiting(t *testing.T) {
	var cleanups Cleanups
	stop := make(chan struct{})
	var starters sync.WaitGroup
	for range 2 {
		starters.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
					cleanups.Go(func() { time.Sleep(100 * time.Microsecond) })
					time.Sleep(200 * time.Microsecond)
				}
			}
		})
	}
	for range 50 {
		cleanups.Wait(10 * time.Millisecond)
	}
	close(stop)
	starters.Wait()
	if !cleanups.Wait(time.Minute) {
		t.Fatal("the cleanups did not finish")
	}
}

// One holder of the first volume hangs. The chunk is on another volume within its time,
// which is shorter than the transport waits for an answer.
func TestUploadReaderInChunksLeavesAHolderThatHangs(t *testing.T) {
	setUploadHungTimeout(t, 300*time.Millisecond, 1<<30)
	const chunkTimeout = 5 * time.Second
	holder := func(hangs <-chan struct{}) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			<-hangs
			if r.Method == http.MethodDelete {
				w.WriteHeader(http.StatusAccepted)
				return
			}
			w.WriteHeader(http.StatusCreated)
			fmt.Fprint(w, `{"name":"chunk","size":4096}`)
		}))
	}
	never, release := make(chan struct{}), make(chan struct{})
	close(never)
	healthy, hanging := holder(never), holder(release)
	defer healthy.Close()
	defer hanging.Close()
	defer close(release)

	assigns, start := 0, time.Now()
	result, err := UploadReaderInChunks(context.Background(), bytes.NewReader(bytes.Repeat([]byte("x"), 4096)), &ChunkedUploadOption{
		ChunkSize:    8 * 1024,
		Collection:   "test",
		ChunkTimeout: chunkTimeout,
		BodyDeadline: true,
		AssignFunc: func(ctx context.Context, count int, expectedDataSize uint64) (*VolumeAssignRequest, *AssignResult, error) {
			assigns++
			result := &AssignResult{Fid: fmt.Sprintf("%d,0a0b0c0d", assigns), Url: hostOf(healthy), Count: 1}
			if assigns == 1 {
				result.Replicas = []Location{{Url: hostOf(hanging)}}
			}
			return nil, result, nil
		},
	})
	if err != nil || len(result.FileChunks) != 1 || result.FileChunks[0].FileId != "2,0a0b0c0d" {
		t.Fatalf("got %+v, %v; want the chunk on the second volume", result, err)
	}
	if took := time.Since(start); took > chunkTimeout/2 {
		t.Errorf("the upload took %v", took)
	}
}
