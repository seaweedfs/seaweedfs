package filersink

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	util_http_client "github.com/seaweedfs/seaweedfs/weed/util/http/client"
)

func TestMain(m *testing.M) {
	util_http.InitGlobalHttpClient()
	os.Exit(m.Run())
}

func TestTargetPathToSourcePath(t *testing.T) {
	tests := []struct {
		name        string
		targetRoot  string
		sourceRoot  string
		targetPath  string
		incremental bool
		wantPath    util.FullPath
		wantOK      bool
	}{
		{
			name:       "basic mapping",
			targetRoot: "/target",
			sourceRoot: "/source",
			targetPath: "/target/path/file.txt",
			wantPath:   "/source/path/file.txt",
			wantOK:     true,
		},
		{
			// incremental keys carry a date prefix that can't be reversed; unmappable
			name:        "incremental sink is unmappable",
			targetRoot:  "/target",
			sourceRoot:  "/source",
			targetPath:  "/target/2026-06-09/path/file.txt",
			incremental: true,
			wantPath:    "",
			wantOK:      false,
		},
		{
			name:       "trailing slash roots",
			targetRoot: "/target/",
			sourceRoot: "/source/",
			targetPath: "/target/path/file.txt",
			wantPath:   "/source/path/file.txt",
			wantOK:     true,
		},
		{
			name:       "root target mapping",
			targetRoot: "/",
			sourceRoot: "/source",
			targetPath: "/path/file.txt",
			wantPath:   "/source/path/file.txt",
			wantOK:     true,
		},
		{
			name:       "target root itself",
			targetRoot: "/target",
			sourceRoot: "/source",
			targetPath: "/target",
			wantPath:   "/source",
			wantOK:     true,
		},
		{
			name:       "outside target root",
			targetRoot: "/target",
			sourceRoot: "/source",
			targetPath: "/other/path/file.txt",
			wantPath:   "",
			wantOK:     false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fs := &FilerSink{
				dir:           tc.targetRoot,
				isIncremental: tc.incremental,
				filerSource: &source.FilerSource{
					Dir: tc.sourceRoot,
				},
			}

			gotPath, ok := fs.targetPathToSourcePath(tc.targetPath)
			if ok != tc.wantOK {
				t.Fatalf("ok mismatch: got %v, want %v", ok, tc.wantOK)
			}
			if gotPath != tc.wantPath {
				t.Fatalf("path mismatch: got %q, want %q", gotPath, tc.wantPath)
			}
		})
	}
}

// FilerSink must reject chunks whose received byte count disagrees with the
// source filer metadata, instead of silently writing 0-byte needles with the
// source size in the destination metadata.
func TestValidateReplicatedChunkSize(t *testing.T) {
	const fid = "74,047d16a94aa581"

	tests := []struct {
		name         string
		expectedSize uint64
		readSize     int
		etag         string
		wantErr      bool
	}{
		{
			name:         "healthy",
			expectedSize: 5171,
			readSize:     5171,
			wantErr:      false,
		},
		{
			name:         "legitimately empty file",
			expectedSize: 0,
			readSize:     0,
			wantErr:      false,
		},
		{
			name:         "zero-byte read for non-empty source",
			expectedSize: 5171,
			readSize:     0,
			wantErr:      true,
		},
		{
			name:         "short read",
			expectedSize: 5171,
			readSize:     100,
			wantErr:      true,
		},
		{
			name:         "over-read (server returned more than metadata)",
			expectedSize: 5171,
			readSize:     8192,
			wantErr:      true,
		},
		{
			name:         "truncated chunk: the whole needle its ETag names",
			expectedSize: 5171,
			readSize:     8192,
			etag:         util.Base64Encode(util.Md5(make([]byte, 8192))),
			wantErr:      false,
		},
		{
			name:         "truncated chunk written under digest sha256",
			expectedSize: 5171,
			readSize:     8192,
			etag:         util.Base64Encode(util.Md5For(util.DigestSha256, make([]byte, 8192))),
			wantErr:      false,
		},
		{
			name:         "over-read of other bytes than the ETag names",
			expectedSize: 5171,
			readSize:     8192,
			etag:         util.Base64Encode(util.Md5([]byte("other"))),
			wantErr:      true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			chunk := &filer_pb.FileChunk{FileId: fid, Size: tc.expectedSize, ETag: tc.etag}

			gotErr := validateReplicatedRead(chunk, make([]byte, tc.readSize))

			if tc.wantErr {
				if gotErr == nil {
					t.Fatalf("expected error, got nil (read=%d expected=%d)",
						tc.readSize, tc.expectedSize)
				}
				if !errors.Is(gotErr, errChunkSizeMismatch) {
					t.Fatalf("expected errChunkSizeMismatch, got %v", gotErr)
				}
				if !strings.Contains(gotErr.Error(), fid) {
					t.Fatalf("error %q does not mention chunk id %q", gotErr, fid)
				}
				return
			}
			if gotErr != nil {
				t.Fatalf("unexpected read-size error: %v", gotErr)
			}
		})
	}
}

func TestValidateReplicatedEncryptedRead(t *testing.T) {
	key := util.GenCipherKey()
	encrypt := func(data []byte) []byte {
		t.Helper()
		stored, err := util.Encrypt(data, key)
		if err != nil {
			t.Fatal(err)
		}
		return stored
	}
	plain := make([]byte, 24576)
	rand.Read(plain)
	stored := encrypt(plain)
	corrupt := bytes.Clone(stored)
	corrupt[len(corrupt)/2] ^= 1

	// Use the same logical size for compressible and incompressible data.
	text := bytes.Repeat(plain[:64], len(plain)/64)
	gz, err := util.GzipData(text)
	if err != nil {
		t.Fatal(err)
	}
	compressed := encrypt(gz)
	size := uint64(len(plain))
	tag := func(data []byte) string {
		return util.Base64Encode(util.Md5For(util.DigestSha256, data))
	}
	for _, tc := range []struct {
		name       string
		data       []byte
		key        []byte
		compressed bool
		size       uint64
		etag       string
		wantErr    bool
	}{
		{"encrypted", stored, key, false, size, "", false},
		{"compressed then encrypted", compressed, key, true, size, "", false},
		{"gzip already decoded by HTTP", text, nil, true, size, "", false},
		{"wrong key", stored, util.GenCipherKey(), false, size, "", true},
		{"short ciphertext matching size", stored[:size], key, false, size, "", true},
		{"bit flip", corrupt, key, false, size, tag(plain), true},
		{"bit flip matching size", corrupt, key, false, uint64(len(corrupt)), "", true},
		{"invalid gzip header", encrypt([]byte("invalid")), key, true, size, "", true},
		{"short gzip trailer", encrypt(gz[:len(gz)-1]), key, true, size, "", true},
		{"wrong logical size", stored, key, false, size + 1, tag(plain), true},
		{"truncate", stored, key, false, size - 1, tag(plain), false},
		{"truncate compressed", compressed, key, true, size - 1, tag(text), false},
		{"truncate without ETag", stored, key, false, size - 1, "", false},
		{"truncate compressed without ETag", compressed, key, true, size - 1, "", false},
		{"truncate with the ETag of other bytes", stored, key, false, size - 1, tag(text), false},
		{"truncate with wrong key", stored, util.GenCipherKey(), false, size - 1, tag(plain), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			chunk := &filer_pb.FileChunk{
				FileId: "74,047d16a94aa581", Size: tc.size, ETag: tc.etag,
				CipherKey: tc.key, IsCompressed: tc.compressed,
			}
			data := bytes.Clone(tc.data)
			err := validateReplicatedRead(chunk, data)
			if tc.wantErr {
				if !errors.Is(err, errChunkSizeMismatch) || isRetryableNetworkError(err) {
					t.Fatalf("want permanent read mismatch, got %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(data, tc.data) {
				t.Fatal("validation changed the bytes to upload")
			}
		})
	}
}

// End-to-end regression :
// a source volume that responds 200 OK with Content-Length: 0
// for a chunk that filer metadata claims is 5171 bytes must be rejected
// by fetchAndWrite with a (non-retriable) size mismatch error,
// instead of being silently propagated to the destination as a 0-byte needle.
func TestFetchAndWriteRejectsZeroByteSource(t *testing.T) {
	const fid = "74,047d16a94aa581"
	const expectedSize uint64 = 5171

	// Shorten retry backoff so a fail-fast test that briefly enters the retry
	// loop doesn't pay the production 1s+ wait. Scoped to this test so any
	// future test in the package keeps the production constant.
	prevRetryWaitTime := util.RetryWaitTime
	util.RetryWaitTime = 100 * time.Millisecond
	t.Cleanup(func() { util.RetryWaitTime = prevRetryWaitTime })

	var hits atomic.Int32
	sourceServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/octet-stream")
		w.WriteHeader(http.StatusOK)
		// Intentionally write no body — mimic the buggy volume response.
	}))
	defer sourceServer.Close()

	serverAddr := strings.TrimPrefix(sourceServer.URL, "http://")

	filerSrc := &source.FilerSource{}
	if err := filerSrc.DoInitialize(serverAddr, serverAddr, "/", true); err != nil {
		t.Fatalf("filerSource.DoInitialize: %v", err)
	}

	fs := &FilerSink{
		filerSource: filerSrc,
		address:     serverAddr,
		dir:         "/dst",
		executor:    util.NewLimitedConcurrentExecutor(1),
	}
	fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))

	sourceChunk := &filer_pb.FileChunk{
		FileId: fid,
		Size:   expectedSize,
	}

	done := make(chan struct {
		fileId string
		err    error
	}, 1)
	go func() {
		stored, gotErr := fs.fetchAndWrite(sourceChunk, "/dst/index.bin", nil, "")
		done <- struct {
			fileId string
			err    error
		}{stored.GetFileId(), gotErr}
	}()

	select {
	case result := <-done:
		if result.err == nil {
			t.Fatalf("expected size mismatch error, got nil (fileId=%q)", result.fileId)
		}
		if !errors.Is(result.err, errChunkSizeMismatch) {
			t.Fatalf("expected errChunkSizeMismatch, got %v", result.err)
		}
		if !strings.Contains(result.err.Error(), "5171") {
			t.Fatalf("error %q does not mention expected size 5171", result.err)
		}
		if !strings.Contains(result.err.Error(), fid) {
			t.Fatalf("error %q does not mention chunk id %q", result.err, fid)
		}
		if h := hits.Load(); h != 1 {
			t.Fatalf("expected exactly 1 source hit (fail-fast), got %d", h)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("fetchAndWrite did not return within 5s (retry loop not aborted on size mismatch); hits=%d", hits.Load())
	}
}

type timeoutErr struct{}

func (timeoutErr) Error() string   { return "synthetic timeout" }
func (timeoutErr) Timeout() bool   { return true }
func (timeoutErr) Temporary() bool { return true }

// A transient network failure (interrupted read, idle-deadline timeout while
// the destination reads the upload body, reset/broken pipe) must route through
// the escalating backoff so an overloaded destination can recover instead of
// being hammered. The volume server returns its idle timeout as a JSON error
// string, so the text path matters as much as the net.Error interface.
func TestIsRetryableNetworkError(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"eof", io.EOF, true},
		{"unexpected eof", io.ErrUnexpectedEOF, true},
		{"volume idle timeout json", fmt.Errorf("upload result: read tcp 10.0.0.1:8082->10.0.0.1:54848: i/o timeout"), true},
		{"volume idle timeout capitalized", fmt.Errorf("Upload result: read tcp 10.0.0.1:8082->10.0.0.1:54848: I/O timeout"), true},
		{"connection reset", fmt.Errorf("upload data: write tcp ...: connection reset by peer"), true},
		{"connection reset capitalized", fmt.Errorf("Connection reset by peer"), true},
		{"broken pipe", fmt.Errorf("broken pipe"), true},
		{"broken pipe capitalized", fmt.Errorf("Broken pipe"), true},
		{"net.Error timeout", fmt.Errorf("dial: %w", timeoutErr{}), true},
		{"expired deadline", fmt.Errorf("read: %w", context.DeadlineExceeded), true},
		{"unanswered assign", fmt.Errorf("assign volume: %w", status.Error(codes.DeadlineExceeded, "context deadline exceeded")), true},
		{"cancelled", fmt.Errorf("read: %w", context.Canceled), false},
		{"size mismatch is permanent", errChunkSizeMismatch, false},
		{"unrelated error", errors.New("not found"), false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := isRetryableNetworkError(tc.err); got != tc.want {
				t.Fatalf("isRetryableNetworkError(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

// Lock in that the errChunkSizeMismatch sentinel survives the wrap in
// replicateOneChunk + pass-through in util.Retry, so filer_sink.go's
// errors.Is check actually fires.
func TestReplicateChunksPreservesSizeMismatchSentinel(t *testing.T) {
	const fid = "74,047d16a94aa581"
	const expectedSize uint64 = 5171

	sourceServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.WriteHeader(http.StatusOK)
	}))
	defer sourceServer.Close()

	serverAddr := strings.TrimPrefix(sourceServer.URL, "http://")

	filerSrc := &source.FilerSource{}
	if err := filerSrc.DoInitialize(serverAddr, serverAddr, "/", true); err != nil {
		t.Fatalf("filerSource.DoInitialize: %v", err)
	}

	fs := &FilerSink{
		filerSource: filerSrc,
		address:     serverAddr,
		dir:         "/dst",
		executor:    util.NewLimitedConcurrentExecutor(1),
	}
	fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))

	sourceChunks := []*filer_pb.FileChunk{{FileId: fid, Size: expectedSize}}

	_, err := fs.replicateChunks(nil, sourceChunks, "/dst/index.bin", nil, "")
	if err == nil {
		t.Fatal("expected error from replicateChunks, got nil")
	}
	if !errors.Is(err, errChunkSizeMismatch) {
		t.Fatalf("error chain broken: errors.Is(err, errChunkSizeMismatch) = false; got %v", err)
	}
}

// sourceSupersedes decides whether to skip a stale replayed event. The replayed
// mtime is fixed; the table varies what the source lookup returned.
func TestSourceSupersedes(t *testing.T) {
	const eventNs int64 = 5_000_000_500 // the version being replayed (sec 5, ns 500)

	withMtime := func(sec int64, ns int32) *filer_pb.Entry {
		return &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{Mtime: sec, MtimeNs: ns}}
	}

	tests := []struct {
		name      string
		entry     *filer_pb.Entry
		lookupErr error
		want      bool
	}{
		// deleted on source: ErrNotFound in several shapes, all read as gone -> skip
		{"not-found sentinel", nil, filer_pb.ErrNotFound, true},
		{"not-found wrapped", nil, fmt.Errorf("lookup /x: %w", filer_pb.ErrNotFound), true},
		{"not-found as string (gRPC)", nil, errors.New("rpc error: " + filer_pb.ErrNotFound.Error()), true},
		{"nil entry, nil error", nil, nil, true},
		// transient lookup failure must NOT skip a possibly-live file
		{"network error", nil, errors.New("dial tcp: i/o timeout"), false},
		// live entry: compare full-ns mtime against the replayed version
		{"source strictly newer", withMtime(5, 600), nil, true},
		{"source same version", withMtime(5, 500), nil, false},
		{"source older (out-of-order replay)", withMtime(5, 400), nil, false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := sourceSupersedes("/source/x/config", tc.entry, tc.lookupErr, eventNs)
			if got != tc.want {
				t.Fatalf("sourceSupersedes = %v, want %v", got, tc.want)
			}
		})
	}
}

// An epoch/unset replayed mtime (0) must not block "gone" detection: a deleted
// source still reports superseded so the event is skipped instead of wedging on
// permanent retries. A live source stays not-superseded — no valid mtime to compare.
func TestSourceSupersedesEpochMtime(t *testing.T) {
	live := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{Mtime: 5, MtimeNs: 600}}
	if !sourceSupersedes("/source/x", nil, filer_pb.ErrNotFound, 0) {
		t.Fatal("epoch-mtime deleted source must be reported gone")
	}
	if sourceSupersedes("/source/x", live, nil, 0) {
		t.Fatal("epoch-mtime live source must not be reported superseded")
	}
}

// An incremental sink's dated target keys cannot be mapped back to a source
// path, so supersession is unverifiable: the gate must stop after the bounded
// attempts and propagate instead of spinning forever.
func TestManifestResolveRetryGateUnverifiableSupersessionBounded(t *testing.T) {
	fs := &FilerSink{isIncremental: true, dir: "/backup"}
	gate := fs.manifestResolveRetryGate("/backup/2026-07-10/buckets/x/f.pt", entryWithMtimeNs(123), "3,01abc", fs.newMissingSourceChunkGate("3,01abc"))
	resolveErr := errors.New("LookupFileId volume id 3: not found")
	for i := 1; i < maxUnverifiableResolveAttempts; i++ {
		if !gate(resolveErr) {
			t.Fatalf("attempt %d: gate must keep retrying before the bound", i)
		}
	}
	if gate(resolveErr) {
		t.Error("gate must propagate once the bound is reached with supersession unverifiable")
	}
}

// Non-transient resolve errors (corrupt manifest data, bad file ids) must
// propagate immediately — before any attempt counting or supersession
// mapping — so the configured metadata error policy applies, instead of
// retrying until the source is superseded.
func TestManifestResolveRetryGateNonTransientPropagates(t *testing.T) {
	fs := &FilerSink{dir: "/backup"}
	gate := fs.manifestResolveRetryGate("/backup/buckets/x/f.pt", entryWithMtimeNs(123), "3,01abc", fs.newMissingSourceChunkGate("3,01abc"))
	permanentErrs := []error{
		errors.New("fail to unmarshal manifest 3,01abc: proto: cannot parse invalid wire-format data"),
		errors.New("invalid fileId abc"),
	}
	for _, err := range permanentErrs {
		if gate(err) {
			t.Errorf("non-transient error must propagate immediately: %v", err)
		}
	}
	if !gate(errors.New("LookupFileId volume id 3: not found")) {
		t.Error("transient lookup race must keep retrying on the first attempt")
	}
	if isTransientResolveError(nil) {
		t.Error("isTransientResolveError(nil) must be false")
	}
}

// sourceFilerServer answers as a source filer that still holds the entry,
// unchanged, while its master locates the chunk's volume only for the volume ids
// in resolvable, which it serves from volumeUrl. With none listed it is a cluster
// that has vacuumed the volume away — or lost every replica of it.
type sourceFilerServer struct {
	filer_pb.UnimplementedSeaweedFilerServer
	mtime         int64
	volumeUrl     string
	resolvable    []string
	entry         *filer_pb.Entry
	lookupDelay   time.Duration
	lookupFn      func(dir, name string) (*filer_pb.Entry, error)
	volumeLookups *atomic.Int32
	// unanswered makes lookups fail as when the filer gets no answer from its master
	unanswered bool
}

func (s *sourceFilerServer) LookupVolume(ctx context.Context, req *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	if s.volumeLookups != nil {
		s.volumeLookups.Add(int32(len(req.VolumeIds)))
	}
	locationsMap := make(map[string]*filer_pb.Locations)
	for _, vid := range req.VolumeIds {
		if slices.Contains(s.resolvable, vid) {
			locationsMap[vid] = &filer_pb.Locations{
				Locations: []*filer_pb.Location{{Url: s.volumeUrl}},
			}
			continue
		}
		// a filer fails the whole call, and gRPC drops the response
		if s.unanswered {
			return nil, fmt.Errorf("provider lookup failed: no answer to the volume lookup: no master available\nvolume %s not found", vid)
		}
		return nil, fmt.Errorf("provider lookup failed: master volume lookup errors: volume %s: volume id %s not found\nvolume %s not found", vid, vid, vid)
	}
	return &filer_pb.LookupVolumeResponse{LocationsMap: locationsMap}, nil
}

func (s *sourceFilerServer) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if s.lookupDelay > 0 {
		select {
		case <-time.After(s.lookupDelay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if s.lookupFn != nil {
		entry, err := s.lookupFn(req.Directory, req.Name)
		return &filer_pb.LookupDirectoryEntryResponse{Entry: entry}, err
	}
	if s.entry != nil {
		return &filer_pb.LookupDirectoryEntryResponse{Entry: s.entry}, nil
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{
		Name:       req.Name,
		Attributes: &filer_pb.FuseAttributes{Mtime: s.mtime},
	}}, nil
}

// liveVolume serves a chunk read the way a healthy volume server would, so the
// sink's probe finds the source still producing data.
func liveVolume(t *testing.T) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("chunk bytes"))
	}))
	t.Cleanup(server.Close)
	return strings.TrimPrefix(server.URL, "http://")
}

func startSourceFiler(t *testing.T, mtime int64, volumeUrl string, resolvable ...string) *source.FilerSource {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, &sourceFilerServer{mtime: mtime, volumeUrl: volumeUrl, resolvable: resolvable})
	go server.Serve(listener)
	t.Cleanup(func() { server.Stop(); pb.InvalidateGrpcConnection(listener.Addr().String()) })

	address := listener.Addr().String()
	filerSrc := &source.FilerSource{}
	if err := filerSrc.DoInitialize(address, address, "/src", false); err != nil {
		t.Fatalf("filerSource.DoInitialize: %v", err)
	}
	filerSrc.SetGrpcDialOption(grpc.WithTransportCredentials(insecure.NewCredentials()))
	return filerSrc
}

func startSourceFilerWithEntry(t *testing.T, entry *filer_pb.Entry, volumeUrl string, resolvable ...string) *source.FilerSource {
	t.Helper()
	return startSourceFilerServer(t, &sourceFilerServer{volumeUrl: volumeUrl, resolvable: resolvable, entry: entry})
}

func startSourceFilerServer(t *testing.T, impl filer_pb.SeaweedFilerServer) *source.FilerSource {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, impl)
	go server.Serve(listener)
	t.Cleanup(func() { server.Stop(); pb.InvalidateGrpcConnection(listener.Addr().String()) })

	address := listener.Addr().String()
	filerSrc := &source.FilerSource{}
	if err := filerSrc.DoInitialize(address, address, "/src", false); err != nil {
		t.Fatalf("filerSource.DoInitialize: %v", err)
	}
	filerSrc.SetGrpcDialOption(grpc.WithTransportCredentials(insecure.NewCredentials()))
	return filerSrc
}

// recordingFilerServer is a destination filer that counts CreateEntry and
// UpdateEntry calls and answers entry lookups from a fixed entry.
type recordingFilerServer struct {
	filer_pb.UnimplementedSeaweedFilerServer
	existing   *filer_pb.Entry
	creates    atomic.Int32
	updates    atomic.Int32
	renames    atomic.Int32
	lastCreate atomic.Pointer[filer_pb.Entry]
	lastUpdate atomic.Pointer[filer_pb.Entry]
	// lastSignatures are the signatures of the last create or update
	lastSignatures atomic.Pointer[[]int32]
	lastCondition  atomic.Pointer[filer_pb.WriteCondition]
	// updateCode, when not OK, is the code UpdateEntry refuses with
	updateCode atomic.Uint32
}

func (s *recordingFilerServer) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if s.existing == nil {
		return &filer_pb.LookupDirectoryEntryResponse{}, filer_pb.ErrNotFound
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: s.existing}, nil
}

func (s *recordingFilerServer) CreateEntry(ctx context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	s.creates.Add(1)
	s.lastCreate.Store(req.Entry)
	s.lastSignatures.Store(&req.Signatures)
	return &filer_pb.CreateEntryResponse{}, nil
}

func (s *recordingFilerServer) UpdateEntry(ctx context.Context, req *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	s.updates.Add(1)
	s.lastUpdate.Store(req.Entry)
	s.lastSignatures.Store(&req.Signatures)
	s.lastCondition.Store(req.Condition)
	if code := codes.Code(s.updateCode.Load()); code != codes.OK {
		return nil, status.Error(code, "refused")
	}
	return &filer_pb.UpdateEntryResponse{}, nil
}

func (s *recordingFilerServer) AtomicRenameEntry(ctx context.Context, req *filer_pb.AtomicRenameEntryRequest) (*filer_pb.AtomicRenameEntryResponse, error) {
	s.renames.Add(1)
	return &filer_pb.AtomicRenameEntryResponse{}, nil
}

func startRecordingFiler(t *testing.T, existing *filer_pb.Entry) (*recordingFilerServer, string) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	impl := &recordingFilerServer{existing: existing}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, impl)
	go server.Serve(listener)
	t.Cleanup(func() { server.Stop(); pb.InvalidateGrpcConnection(listener.Addr().String()) })
	return impl, listener.Addr().String()
}

// A chunk the source cluster cannot produce must stop being retried once the
// grace period is up. Before, the retry loop ran forever: the sync job never
// completed, so it held its slot and pinned the offset watermark at the event
// ahead of it, and filer.sync never checkpointed again.
func TestFetchAndWriteStopsOnMissingSourceChunk(t *testing.T) {
	prevRetryWaitTime, prevGrace := util.RetryWaitTime, sourceRecoveryGrace
	util.RetryWaitTime = 100 * time.Millisecond
	sourceRecoveryGrace = 500 * time.Millisecond
	t.Cleanup(func() {
		util.RetryWaitTime, sourceRecoveryGrace = prevRetryWaitTime, prevGrace
	})

	live := &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{Mtime: 5},
		Chunks:     []*filer_pb.FileChunk{{FileId: "5617,01abc", Size: 10}},
	}
	filerSrc := startSourceFilerWithEntry(t, live, "")

	fs := &FilerSink{
		filerSource: filerSrc,
		dir:         "/dst",
		executor:    util.NewLimitedConcurrentExecutor(1),
	}
	fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))

	done := make(chan error, 1)
	go func() {
		_, fetchErr := fs.fetchAndWrite(&filer_pb.FileChunk{FileId: "5617,01abc", Size: 10}, "/dst/x.bin", live, "")
		done <- fetchErr
	}()

	select {
	case fetchErr := <-done:
		if !errors.Is(fetchErr, errSourceChunkMissing) {
			t.Fatalf("expected errSourceChunkMissing, got %v", fetchErr)
		}
		if !errors.Is(fetchErr, source.ErrVolumeNotFound) {
			t.Fatalf("expected the underlying lookup failure to survive, got %v", fetchErr)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("fetchAndWrite is still retrying a chunk the source cannot produce")
	}
}

// The gate waits out the shapes a restarting volume server produces, and only
// gives up once the source has been saying "gone" for the whole grace period.
// The wait belongs to the volume: a vacuumed one takes every file it held with
// it, and waiting it out per file would stall the sync for as long as it holds
// files.
func TestMissingSourceChunkGate(t *testing.T) {
	volumeGone := fmt.Errorf("read part 5617,01abc: %w", source.ErrVolumeNotFound)
	needleGone := fmt.Errorf("read part 5617,01abc: 404 Not Found: %w", util_http.ErrNotFound)

	fs := &FilerSink{}
	gate := fs.newMissingSourceChunkGate("5617,01abc")
	for _, err := range []error{volumeGone, needleGone} {
		if gate.isPermanent(err) {
			t.Fatalf("must keep retrying inside the grace period: %v", err)
		}
	}
	if got := gate.wrap(volumeGone); errors.Is(got, errSourceChunkMissing) {
		t.Fatalf("must not mark permanent while still retrying: %v", got)
	}

	// an unrelated failure is not the source answering "gone": it must not start a wait
	other := fs.newMissingSourceChunkGate("5618,01abc")
	other.isPermanent(errors.New("connection reset by peer"))
	if _, found := fs.missingVolumes.Load("5618"); found {
		t.Fatal("a non-missing error must not start the volume's wait")
	}

	// a second file in the same volume inherits that wait instead of restarting it
	fs.missingVolumes.Store("5617", time.Now().Add(-2*sourceRecoveryGrace))
	second := fs.newMissingSourceChunkGate("5617,02def")
	if !second.isPermanent(volumeGone) {
		t.Fatal("a later file must inherit the wait its volume already served")
	}
	wrapped := second.wrap(volumeGone)
	if !errors.Is(wrapped, errSourceChunkMissing) || !errors.Is(wrapped, source.ErrVolumeNotFound) {
		t.Fatalf("wrapped error lost a sentinel: %v", wrapped)
	}
	if second.wrap(nil) != nil {
		t.Fatal("a successful retry must not be turned into an error")
	}

	// the volume answering again clears the wait it had served
	fs.sourceServed("5617,09fff")
	if _, found := fs.missingVolumes.Load("5617"); found {
		t.Fatal("a served chunk must clear its volume's wait")
	}

	// a needle not-found answer keeps its own clock: the volume staying alive
	// for other needles must not restart the wait for the one that is gone
	fs.missingNeedles.Store("5619,01abc", time.Now().Add(-2*sourceRecoveryGrace))
	needleGate := fs.newMissingSourceChunkGate("5619,01abc")
	fs.sourceServed("5619,02def")
	if !needleGate.isPermanent(needleGone) {
		t.Fatal("a needle 404 must keep aging while its volume serves other needles")
	}

	// one needle's elapsed wait must not cut short a different needle's
	fresh := fs.newMissingSourceChunkGate("5619,03ghi")
	if fresh.isPermanent(needleGone) {
		t.Fatal("a different needle on the same volume must get its own wait")
	}

	// the needle itself serving again is the only thing that restarts its wait
	fs.sourceServed("5619,01abc")
	if needleGate.isPermanent(needleGone) {
		t.Fatal("a needle that serves again must restart its wait")
	}
}

// A manifest read proves its volume is back, as a data chunk read does. A wait
// left from an earlier outage would let the next one give up at its first lookup.
func TestReplicateManifestClearsItsVolumeWait(t *testing.T) {
	prevRetryWaitTime := util.RetryWaitTime
	util.RetryWaitTime = 2 * time.Second // one retry; the loop needs more than its first wait to run
	t.Cleanup(func() { util.RetryWaitTime = prevRetryWaitTime })

	packed := []*filer_pb.FileChunk{{FileId: "5,01637037d6", Size: 10}}
	filer_pb.BeforeEntrySerialization(packed)
	manifest, err := proto.Marshal(&filer_pb.FileChunkManifest{Chunks: packed})
	if err != nil {
		t.Fatal(err)
	}
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write(manifest) }))
	defer volume.Close()

	live := &filer_pb.Entry{
		Name:       "x.bin",
		Attributes: &filer_pb.FuseAttributes{Mtime: 5},
		Chunks:     []*filer_pb.FileChunk{{FileId: "6,03637037d6", Size: 10, IsChunkManifest: true}},
	}
	fs := &FilerSink{
		filerSource: startSourceFilerWithEntry(t, live, strings.TrimPrefix(volume.URL, "http://"), "6"),
		dir:         "/dst",
		executor:    util.NewLimitedConcurrentExecutor(1),
	}
	fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))
	expired := time.Now().Add(-2 * sourceRecoveryGrace)
	fs.missingVolumes.Store("6", expired)
	fs.missingVolumes.Store("5", expired)

	if _, err := fs.replicateChunks(context.Background(), live.GetChunks(), "/dst/x.bin", live, ""); err == nil {
		t.Fatal("the manifest's data chunk has no volume, so replication must fail")
	}
	if _, found := fs.missingVolumes.Load("6"); found {
		t.Error("a manifest read must clear its volume's wait")
	}
	if _, found := fs.missingVolumes.Load("5"); !found {
		t.Error("a failed read must keep its volume's wait")
	}
}

// memoryVolume is a volume server that keeps what is uploaded to it.
type memoryVolume struct {
	mu      sync.Mutex
	data    map[string][]byte
	gzipped map[string]bool
}

func (v *memoryVolume) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	fid := strings.TrimPrefix(r.URL.Path, "/")
	if r.Method == http.MethodGet {
		v.mu.Lock()
		defer v.mu.Unlock()
		w.Header().Set("Content-Type", "text/plain")
		w.Write(v.data[fid])
		return
	}
	form, err := r.MultipartReader()
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	part, err := form.NextPart()
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	data, _ := io.ReadAll(part)
	v.mu.Lock()
	defer v.mu.Unlock()
	v.data[fid], v.gzipped[fid] = data, part.Header.Get("Content-Encoding") == "gzip"
	w.WriteHeader(http.StatusCreated)
	fmt.Fprintf(w, `{"size":%d}`, len(data))
}

// open returns the bytes a reader of chunk gets.
func (v *memoryVolume) open(t *testing.T, chunk *filer_pb.FileChunk) []byte {
	t.Helper()
	v.mu.Lock()
	data, gzipped := v.data[chunk.GetFileIdString()], v.gzipped[chunk.GetFileIdString()]
	v.mu.Unlock()
	var err error
	if len(chunk.CipherKey) > 0 {
		data, err = util.Decrypt(data, chunk.CipherKey)
		require.NoError(t, err)
		gzipped = chunk.IsCompressed
	}
	if gzipped {
		data, err = util.DecompressData(data)
		require.NoError(t, err)
	}
	return data
}

type cipherTargetFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	cipher   bool
	volume   string
	assigned atomic.Int32
}

func (f *cipherTargetFiler) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	return &filer_pb.GetFilerConfigurationResponse{Cipher: f.cipher}, nil
}

func (f *cipherTargetFiler) AssignVolume(context.Context, *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
	return &filer_pb.AssignVolumeResponse{
		FileId:   fmt.Sprintf("9,%02x637037d6", f.assigned.Add(1)),
		Count:    1,
		Location: &filer_pb.Location{Url: f.volume, PublicUrl: f.volume},
	}, nil
}

// Every chunk the sink uploads is encrypted if the target filer encrypts, and
// ciphertext copied from an encrypted source is kept as it is either way.
func TestReplicateChunksFollowsTheTargetsEncryption(t *testing.T) {
	plain := bytes.Repeat([]byte("text that compresses well. "), 1000)
	sourceKey := util.GenCipherKey()
	sealed, err := util.Encrypt(plain, sourceKey)
	require.NoError(t, err)
	packed := []*filer_pb.FileChunk{{FileId: "5,01637037d6", Size: uint64(len(plain)), ETag: "listed"}}
	filer_pb.BeforeEntrySerialization(packed)
	manifest, err := proto.Marshal(&filer_pb.FileChunkManifest{Chunks: packed})
	require.NoError(t, err)
	packedSealed := []*filer_pb.FileChunk{{FileId: "5,02637037d6", Size: uint64(len(plain)), CipherKey: sourceKey}}
	filer_pb.BeforeEntrySerialization(packedSealed)
	manifestOfSealed, err := proto.Marshal(&filer_pb.FileChunkManifest{Chunks: packedSealed})
	require.NoError(t, err)

	for name, encrypts := range map[string]bool{"plain target": false, "encrypting target": true} {
		t.Run(name, func(t *testing.T) {
			volume := &memoryVolume{
				data:    map[string][]byte{"5,01637037d6": plain, "5,02637037d6": sealed, "6,03637037d6": manifest, "6,04637037d6": manifestOfSealed},
				gzipped: map[string]bool{},
			}
			server := httptest.NewServer(volume)
			defer server.Close()
			volumeAddress := strings.TrimPrefix(server.URL, "http://")

			listener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			target := grpc.NewServer()
			filer_pb.RegisterSeaweedFilerServer(target, &cipherTargetFiler{cipher: encrypts, volume: volumeAddress})
			go target.Serve(listener)
			t.Cleanup(func() { target.Stop(); pb.InvalidateGrpcConnection(listener.Addr().String()) })

			chunks := []*filer_pb.FileChunk{
				{FileId: "5,01637037d6", Size: uint64(len(plain)), ETag: "plain"},
				{FileId: "5,02637037d6", Size: uint64(len(plain)), CipherKey: sourceKey, ETag: "sealed"},
				{FileId: "6,03637037d6", Size: uint64(len(plain)), IsChunkManifest: true, ETag: "manifest"},
				{FileId: "6,04637037d6", Size: uint64(len(plain)), IsChunkManifest: true, ETag: "manifest of sealed"},
			}
			fs := &FilerSink{
				filerSource:    startSourceFilerWithEntry(t, &filer_pb.Entry{Chunks: chunks}, volumeAddress, "5", "6"),
				grpcAddress:    listener.Addr().String(),
				grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
				dir:            "/dst",
				executor:       util.NewLimitedConcurrentExecutor(1),
			}
			fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))

			copied, err := fs.replicateChunks(context.Background(), chunks, "/dst/x.txt", &filer_pb.Entry{Chunks: chunks}, "")
			require.NoError(t, err)
			for i, chunk := range copied {
				require.Equal(t, chunks[i].ETag, chunk.ETag, "chunk %d keeps the source ETag", i)
			}

			require.Equal(t, plain, volume.open(t, copied[0]))
			require.Equal(t, encrypts, len(copied[0].CipherKey) > 0, "data chunk key")

			require.Equal(t, sealed, volume.data[copied[1].FileId], "ciphertext must be copied as it is")
			require.Equal(t, []byte(sourceKey), copied[1].CipherKey)

			require.Equal(t, encrypts, len(copied[2].CipherKey) > 0, "manifest chunk key")
			listed := &filer_pb.FileChunkManifest{}
			require.NoError(t, proto.Unmarshal(volume.open(t, copied[2]), listed))
			require.Len(t, listed.Chunks, 1)
			filer_pb.AfterEntryDeserialization(listed.Chunks)
			require.Equal(t, encrypts, len(listed.Chunks[0].CipherKey) > 0, "listed chunk key")
			require.Equal(t, "listed", listed.Chunks[0].ETag)
			require.Equal(t, plain, volume.open(t, listed.Chunks[0]))

			require.NotEmpty(t, copied[3].CipherKey, "a manifest that lists a key is encrypted for either target")
			require.False(t, bytes.Contains(volume.data[copied[3].FileId], sourceKey), "the listed key is in the clear")
			listed = &filer_pb.FileChunkManifest{}
			require.NoError(t, proto.Unmarshal(volume.open(t, copied[3]), listed))
			require.Len(t, listed.Chunks, 1)
			filer_pb.AfterEntryDeserialization(listed.Chunks)
			require.Equal(t, []byte(sourceKey), listed.Chunks[0].CipherKey)
			require.Equal(t, sealed, volume.data[listed.Chunks[0].FileId])
		})
	}
}

func TestMissingSourceChunkGateConfirmedNotFound(t *testing.T) {
	confirmed := source.ErrChunkNotFound
	fs := &FilerSink{}
	gate := fs.newMissingSourceChunkGate("5617,01abc")
	if gate.isPermanent(confirmed) {
		t.Fatal("a first 404 must allow a brief recovery window")
	}
	// Only the short confirmed-missing grace has elapsed, not the volume recovery grace.
	fs.confirmedMissingNeedles.Store("5617,01abc", time.Now().Add(-2*confirmedChunkMissingGrace))
	if gate.isPermanent(util_http.ErrNotFound) {
		t.Fatal("an ambiguous 404 must retain the volume recovery grace")
	}
	if gate.isPermanent(source.ErrVolumeNotFound) {
		t.Fatal("an unlocatable volume must retain its recovery grace")
	}
	fs.sourceServed("5617,02def")
	if !gate.isPermanent(confirmed) {
		t.Fatal("confirmed missing needle must expire without the 30-minute wait")
	}
	if !errors.Is(gate.wrap(confirmed), errSourceChunkMissing) {
		t.Fatal("confirmed missing needle must be marked permanent")
	}
	if fs.newMissingSourceChunkGate("5617,03abc").isPermanent(confirmed) {
		t.Fatal("a different needle must get its own recovery window")
	}
	fs.sourceServed("5617,01abc")
	if fs.newMissingSourceChunkGate("5617,01abc").isPermanent(confirmed) {
		t.Fatal("serving the missing needle must reset its recovery window")
	}
}

// A confirmed missing-chunk answer must get its own grace: an ambiguous 404
// for the same needle recorded earlier must not make the confirmed answer
// permanent on sight.
func TestMissingSourceChunkGateConfirmedGraceStartsOnConfirmedAnswer(t *testing.T) {
	confirmed := fmt.Errorf("read part 5617,01abc: 404 Not Found: %w: %w", source.ErrChunkNotFound, util_http.ErrNotFound)
	ambiguous := fmt.Errorf("read part 5617,01abc: 404 Not Found: %w", util_http.ErrNotFound)

	fs := &FilerSink{}
	gate := fs.newMissingSourceChunkGate("5617,01abc")
	// The ambiguous 404 was first seen longer ago than the confirmed grace,
	// though still inside the volume recovery grace.
	fs.missingNeedles.Store("5617,01abc", time.Now().Add(-2*confirmedChunkMissingGrace))
	if gate.isPermanent(ambiguous) {
		t.Fatal("an ambiguous 404 must keep the volume recovery grace")
	}
	if gate.isPermanent(confirmed) {
		t.Fatal("a confirmed missing needle must start its own grace, not inherit an older ambiguous 404")
	}
	if _, found := fs.confirmedMissingNeedles.Load("5617,01abc"); !found {
		t.Fatal("a confirmed missing needle must record when it was first confirmed missing")
	}
	// The confirmed clock started on the confirmed answer: once its own grace
	// has elapsed, it is permanent.
	fs.confirmedMissingNeedles.Store("5617,01abc", time.Now().Add(-2*confirmedChunkMissingGrace))
	if !gate.isPermanent(confirmed) {
		t.Fatal("confirmed missing needle must expire after its own grace")
	}
	fs.sourceServed("5617,01abc")
	if _, found := fs.confirmedMissingNeedles.Load("5617,01abc"); found {
		t.Fatal("serving the needle must clear its confirmed wait")
	}
	if fs.newMissingSourceChunkGate("5617,01abc").isPermanent(confirmed) {
		t.Fatal("serving the needle must reset its confirmed grace")
	}
}

// Unchanged source metadata can still reference vacuumed chunks. Each missing
// file must finish after the short 404 grace so later events can advance, even
// when the sink has not successfully read any other chunk yet.
func TestCreateEntryConfirmedMissingChunksUseShortGrace(t *testing.T) {
	prevGrace := confirmedChunkMissingGrace
	confirmedChunkMissingGrace = 20 * time.Millisecond
	t.Cleanup(func() { confirmedChunkMissingGrace = prevGrace })

	gone := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "Not Found", http.StatusNotFound)
	}))
	defer gone.Close()
	entries := map[string]*filer_pb.Entry{}
	for i, name := range []string{"x.bin", "y.bin"} {
		entries[name] = &filer_pb.Entry{
			Name:       name,
			Attributes: &filer_pb.FuseAttributes{Mtime: 5},
			Chunks:     []*filer_pb.FileChunk{{FileId: fmt.Sprintf("5617,0%dabc", i+1), Size: 10}},
		}
	}
	filerSrc := startSourceFilerServer(t, &sourceFilerServer{
		volumeUrl:  strings.TrimPrefix(gone.URL, "http://"),
		resolvable: []string{"5617"},
		lookupFn: func(dir, name string) (*filer_pb.Entry, error) {
			return entries[name], nil
		},
	})
	dst, dstAddr := startRecordingFiler(t, nil)
	fs := &FilerSink{
		filerSource:    filerSrc,
		dir:            "/dst",
		grpcAddress:    dstAddr,
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		executor:       util.NewLimitedConcurrentExecutor(1),
	}
	fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))
	done := make(chan error, 1)
	go func() {
		for _, name := range []string{"x.bin", "y.bin"} {
			if err := fs.CreateEntry("/dst/"+name, entries[name], nil); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("confirmed missing files should be skipped: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("confirmed 404s waited for the volume recovery grace")
	}
	if dst.creates.Load() != 0 {
		t.Fatal("missing chunk data must not be committed to the destination")
	}
}

// A filer-proxied 404 without X-Volume-Not-Local is the needle lookup's answer:
// the sink gives it the short confirmed-missing grace and skips it without the
// source liveness probe, even when the probe would have succeeded.
func TestCreateEntryProxiedUnmarked404UsesShortGraceWithoutProbe(t *testing.T) {
	prevConfirmed, prevRecovery := confirmedChunkMissingGrace, sourceRecoveryGrace
	confirmedChunkMissingGrace = 20 * time.Millisecond
	sourceRecoveryGrace = 5 * time.Second
	t.Cleanup(func() {
		confirmedChunkMissingGrace, sourceRecoveryGrace = prevConfirmed, prevRecovery
	})

	const probeFid = "5616,01abc"
	var probeHits atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get(util_http.ProxyChunkIdParam) == probeFid {
			probeHits.Add(1)
			_, _ = w.Write([]byte("chunk bytes"))
			return
		}
		http.Error(w, "Not Found", http.StatusNotFound)
	}))
	defer proxy.Close()

	entry := &filer_pb.Entry{
		Name:       "x.bin",
		Attributes: &filer_pb.FuseAttributes{Mtime: 5},
		Chunks:     []*filer_pb.FileChunk{{FileId: "5617,02def", Size: 10}},
	}
	sourceListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	sourceServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(sourceServer, &sourceFilerServer{entry: entry})
	go sourceServer.Serve(sourceListener)
	t.Cleanup(func() { sourceServer.Stop(); pb.InvalidateGrpcConnection(sourceListener.Addr().String()) })

	filerSrc := &source.FilerSource{}
	if err := filerSrc.DoInitialize(strings.TrimPrefix(proxy.URL, "http://"), sourceListener.Addr().String(), "/src", true); err != nil {
		t.Fatalf("DoInitialize: %v", err)
	}
	filerSrc.SetGrpcDialOption(grpc.WithTransportCredentials(insecure.NewCredentials()))

	dst, dstAddr := startRecordingFiler(t, nil)
	fs := &FilerSink{
		filerSource:    filerSrc,
		dir:            "/dst",
		grpcAddress:    dstAddr,
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		executor:       util.NewLimitedConcurrentExecutor(1),
	}
	fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))
	fs.rememberServed(probeFid)

	done := make(chan error, 1)
	go func() {
		done <- fs.CreateEntry("/dst/x.bin", entry, nil)
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("an unmarked proxied 404 should be skipped after the short grace: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("unmarked proxied 404 waited for the volume recovery grace")
	}
	if hits := probeHits.Load(); hits != 0 {
		t.Fatalf("a confirmed missing needle must not run the liveness probe, got %d probe read(s)", hits)
	}
	if dst.creates.Load() != 0 {
		t.Fatal("missing chunk data must not be committed to the destination")
	}
}

// Once the source has lost a chunk for good, holding the sync offset for its
// entry only stops every later event from ever being checkpointed: the bytes are
// not coming back. Skip it loudly instead — but only while the source is
// demonstrably still serving other chunks, since a cluster that cannot locate
// anything is having an outage and skipping would drop live files wholesale.
func TestOnReplicateChunkErrorMissingSourceChunk(t *testing.T) {
	const probe = "5616,01abc"
	liveEntry := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{Mtime: 5}}
	missing := fmt.Errorf("copy 5617,02def: %w: %w", errSourceChunkMissing, source.ErrVolumeNotFound)

	t.Run("source still serving", func(t *testing.T) {
		fs := &FilerSink{filerSource: startSourceFiler(t, 5, liveVolume(t), "5616"), dir: "/dst"}
		fs.rememberServed(probe)

		if err := fs.onReplicateChunkError("/dst/x.bin", liveEntry, missing); err != nil {
			t.Fatalf("expected the entry to be skipped, got %v", err)
		}
	})

	t.Run("needle 404 needs no probe", func(t *testing.T) {
		fs := &FilerSink{filerSource: startSourceFiler(t, 5, ""), dir: "/dst"}
		notFound := fmt.Errorf("copy 5617,02def: %w: %w", errSourceChunkMissing, util_http.ErrNotFound)

		if err := fs.onReplicateChunkError("/dst/x.bin", liveEntry, notFound); err != nil {
			t.Fatalf("a 404 answered by the source is itself proof of liveness, got %v", err)
		}
	})

	t.Run("confirmed missing chunk through the proxy needs no probe", func(t *testing.T) {
		proxied := &source.FilerSource{}
		if err := proxied.DoInitialize("127.0.0.1:1", "127.0.0.1:1", "/src", true); err != nil {
			t.Fatalf("DoInitialize: %v", err)
		}
		fs := &FilerSink{filerSource: proxied, dir: "/dst"}
		notFound := fmt.Errorf("copy 5617,02def: %w: %w", errSourceChunkMissing, source.ErrChunkNotFound)

		if err := fs.onReplicateChunkError("/dst/x.bin", liveEntry, notFound); err != nil {
			t.Fatalf("a confirmed missing needle through the proxy needs no probe, got %v", err)
		}
	})

	t.Run("ambiguous proxied 404 still needs the probe", func(t *testing.T) {
		proxied := &source.FilerSource{}
		if err := proxied.DoInitialize("127.0.0.1:1", "127.0.0.1:1", "/src", true); err != nil {
			t.Fatalf("DoInitialize: %v", err)
		}
		fs := &FilerSink{filerSource: proxied, dir: "/dst"}
		notFound := fmt.Errorf("copy 5617,02def: %w: %w", errSourceChunkMissing, util_http.ErrNotFound)

		if err := fs.onReplicateChunkError("/dst/x.bin", liveEntry, notFound); !errors.Is(err, errSourceChunkMissing) {
			t.Fatalf("a proxied 404 marked not-local only also covers missing locations, so it must not skip without the probe, got %v", err)
		}
	})

	t.Run("source locating nothing", func(t *testing.T) {
		fs := &FilerSink{filerSource: startSourceFiler(t, 5, ""), dir: "/dst"}
		fs.rememberServed(probe)

		if err := fs.onReplicateChunkError("/dst/x.bin", liveEntry, missing); !errors.Is(err, errSourceChunkMissing) {
			t.Fatalf("expected the error to be held for a retry, got %v", err)
		}
	})

	t.Run("probe locates but cannot be read", func(t *testing.T) {
		gone := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "Not Found", http.StatusNotFound)
		}))
		defer gone.Close()
		fs := &FilerSink{
			filerSource: startSourceFiler(t, 5, strings.TrimPrefix(gone.URL, "http://"), "5616"),
			dir:         "/dst",
		}
		fs.rememberServed(probe)

		if err := fs.onReplicateChunkError("/dst/x.bin", liveEntry, missing); !errors.Is(err, errSourceChunkMissing) {
			t.Fatalf("a volume the master lists but no server answers must not license a skip, got %v", err)
		}
	})

	t.Run("nothing served yet", func(t *testing.T) {
		fs := &FilerSink{filerSource: startSourceFiler(t, 5, liveVolume(t), "5616"), dir: "/dst"}

		if err := fs.onReplicateChunkError("/dst/x.bin", liveEntry, missing); !errors.Is(err, errSourceChunkMissing) {
			t.Fatalf("expected the error to be held with no probe to check, got %v", err)
		}
	})

	t.Run("newest probe down, an older one of another volume serving", func(t *testing.T) {
		fs := &FilerSink{filerSource: startSourceFiler(t, 5, liveVolume(t), "5616"), dir: "/dst"}
		fs.rememberServed(probe)
		fs.rememberServed("5618,03abc")

		if err := fs.onReplicateChunkError("/dst/x.bin", liveEntry, missing); err != nil {
			t.Fatalf("one probe the source still serves shows it is not an outage, got %v", err)
		}
	})

	t.Run("restarted with the probes of its previous run", func(t *testing.T) {
		fs := &FilerSink{filerSource: startSourceFiler(t, 5, liveVolume(t), "5616"), dir: "/dst"}
		fs.SeedServedChunks([]string{"5618,03abc", probe})

		if err := fs.onReplicateChunkError("/dst/x.bin", liveEntry, missing); err != nil {
			t.Fatalf("a restarted sync that has served nothing yet must still skip, got %v", err)
		}
	})

	t.Run("restarted, the source serving none of the probes", func(t *testing.T) {
		fs := &FilerSink{filerSource: startSourceFiler(t, 5, ""), dir: "/dst"}
		fs.SeedServedChunks([]string{"5618,03abc", probe})

		if err := fs.onReplicateChunkError("/dst/x.bin", liveEntry, missing); !errors.Is(err, errSourceChunkMissing) {
			t.Fatalf("expected the error to be held while no probe can be read, got %v", err)
		}
	})
}

// The probes are the newest served chunks, one per volume and at most
// maxServedProbes; those taken from a previous run never push out a chunk served
// since.
func TestServedChunksOnePerVolume(t *testing.T) {
	fs := &FilerSink{}
	fs.rememberServed("1,01")
	fs.rememberServed("2,01")
	fs.rememberServed("1,02")
	require.Equal(t, []string{"1,02", "2,01"}, fs.ServedChunks())

	fs = &FilerSink{}
	for v := 1; v <= maxServedProbes+2; v++ {
		fs.rememberServed(fmt.Sprintf("%d,01", v))
	}
	fs.rememberServed("3,02")
	fs.rememberServed("3,03")
	require.Equal(t, []string{"3,03", "10,01", "9,01", "8,01", "7,01", "6,01", "5,01", "4,01"}, fs.ServedChunks())

	fs = &FilerSink{}
	fs.rememberServed("7,05")
	fs.SeedServedChunks([]string{"7,01", "", "8,01", "8,02"})
	require.Equal(t, []string{"7,05", "8,01"}, fs.ServedChunks())

	seeds := make([]string, 0, maxServedProbes+2)
	for v := 1; v <= maxServedProbes+2; v++ {
		seeds = append(seeds, fmt.Sprintf("%d,01", v))
	}
	fs.SeedServedChunks(seeds)
	require.Len(t, fs.ServedChunks(), maxServedProbes)
	require.Equal(t, "7,05", fs.ServedChunks()[0])
}

// An incremental sink's dated target keys cannot be mapped back to a source path,
// so nothing here can tell a vacuumed chunk from a superseded one. Waiting out the
// grace period would stall every such entry for half an hour; propagate instead
// and let filer.backup decide with the event's real source key.
func TestFetchAndWriteMissingSourceChunkUnverifiableSupersession(t *testing.T) {
	prevRetryWaitTime := util.RetryWaitTime
	util.RetryWaitTime = 100 * time.Millisecond
	t.Cleanup(func() { util.RetryWaitTime = prevRetryWaitTime })

	fs := &FilerSink{
		filerSource:   startSourceFiler(t, 5, ""),
		dir:           "/backup",
		isIncremental: true,
		executor:      util.NewLimitedConcurrentExecutor(1),
	}
	fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))

	done := make(chan error, 1)
	go func() {
		_, fetchErr := fs.fetchAndWrite(&filer_pb.FileChunk{FileId: "5617,01abc", Size: 10},
			"/backup/2026-07-10/x.bin", entryWithMtimeNs(5*int64(time.Second)), "")
		done <- fetchErr
	}()

	select {
	case fetchErr := <-done:
		if !errors.Is(fetchErr, source.ErrVolumeNotFound) {
			t.Fatalf("expected the lookup failure to propagate, got %v", fetchErr)
		}
		if errors.Is(fetchErr, errSourceChunkMissing) {
			t.Fatalf("must not write the chunk off without checking supersession: %v", fetchErr)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("fetchAndWrite waited out the grace period with supersession unverifiable")
	}
}

func TestSourceDroppedChunk(t *testing.T) {
	live := &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{Mtime: 5},
		Chunks:     []*filer_pb.FileChunk{{FileId: "5617,02def", Size: 10}},
	}
	fs := &FilerSink{filerSource: startSourceFilerWithEntry(t, live, ""), dir: "/dst"}
	replayed := entryWithMtimeNs(5 * int64(time.Second))

	if !fs.sourceDroppedChunk("/dst/x.bin", "5617,01abc", replayed) {
		t.Fatal("live entry no longer referencing the chunk must count as dropped")
	}
	if fs.sourceDroppedChunk("/dst/x.bin", "5617,02def", replayed) {
		t.Fatal("a chunk the live entry still lists must not count as dropped")
	}
	live.Attributes.Mtime = 4
	if !fs.sourceDroppedChunk("/dst/x.bin", "5617,01abc", replayed) {
		t.Fatal("a live entry stamped older than the replayed version still dropped the chunk")
	}

	replayed.CommitTsNs, live.CommitTsNs = 100, 200
	if !fs.sourceDroppedChunk("/dst/x.bin", "5617,01abc", replayed) {
		t.Fatal("a live entry committed after the replay dropped the chunk")
	}
	live.CommitTsNs, live.Attributes.Mtime = 50, 6
	if fs.sourceDroppedChunk("/dst/x.bin", "5617,01abc", replayed) {
		t.Fatal("a live entry committed before the replay lags the event and cannot prove the chunk dropped")
	}
}

func entryWithMtimeNs(mtimeNs int64) *filer_pb.Entry {
	return &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{
		Mtime:   mtimeNs / int64(time.Second),
		MtimeNs: int32(mtimeNs % int64(time.Second)),
	}}
}

func TestSourceMovedOn(t *testing.T) {
	live := &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{Mtime: 5},
		Chunks:     []*filer_pb.FileChunk{{FileId: "5617,02def", Size: 10}},
	}
	replayed := &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{Mtime: 5},
		Chunks:     []*filer_pb.FileChunk{{FileId: "5617,01abc", Size: 10}},
	}

	fs := &FilerSink{filerSource: startSourceFilerWithEntry(t, live, ""), dir: "/dst"}
	if !fs.sourceMovedOn("/dst/x.bin", replayed) {
		t.Fatal("same-mtime entry with different chunks is moved on")
	}
	replayed.Chunks = live.Chunks
	if fs.sourceMovedOn("/dst/x.bin", replayed) {
		t.Fatal("identical chunks at equal mtime is the same version")
	}
	live.Attributes.Mtime = 6
	if !fs.sourceMovedOn("/dst/x.bin", replayed) {
		t.Fatal("newer mtime is still moved on")
	}
	live.Attributes.Mtime = 4
	if fs.sourceMovedOn("/dst/x.bin", replayed) {
		t.Fatal("identical chunks under an older mtime is a timestamp change, not a new version")
	}
	replayed.Chunks = []*filer_pb.FileChunk{{FileId: "5617,01abc", Size: 10}}
	if !fs.sourceMovedOn("/dst/x.bin", replayed) {
		t.Fatal("a live entry stamped older but holding different chunks has moved on")
	}
	live.CommitTsNs, replayed.CommitTsNs = 20, 10
	if !fs.sourceMovedOn("/dst/x.bin", replayed) {
		t.Fatal("a rewrite committed after the replay has moved on whatever its mtime")
	}
	live.CommitTsNs = 5
	if fs.sourceMovedOn("/dst/x.bin", replayed) {
		t.Fatal("a live entry committed before the replay lags the event and proves nothing")
	}
	live.CommitTsNs = 0
	if fs.sourceMovedOn("/dst/x.bin", replayed) {
		t.Fatal("an unstamped live entry predates a stamped replay")
	}
	live.CommitTsNs, live.Attributes.Mtime = 5, 6
	if fs.sourceMovedOn("/dst/x.bin", replayed) {
		t.Fatal("a lagging live entry with a newer mtime still predates the replay")
	}
}

// A source that accepts the lookup but never answers must not hang the
// supersession probe: the bounded context gives up and replication continues.
func TestSourceMovedOnStalledLookupContinues(t *testing.T) {
	prev := sourceLookupTimeout
	sourceLookupTimeout = 200 * time.Millisecond
	t.Cleanup(func() { sourceLookupTimeout = prev })

	replayed := &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{Mtime: 5},
		Chunks:     []*filer_pb.FileChunk{{FileId: "5617,01abc", Size: 10}},
	}
	fs := &FilerSink{
		filerSource: startSourceFilerServer(t, &sourceFilerServer{lookupDelay: 30 * time.Second}),
		dir:         "/dst",
	}
	start := time.Now()
	if fs.sourceMovedOn("/dst/x.bin", replayed) {
		t.Fatal("an unanswered lookup cannot prove supersession")
	}
	if time.Since(start) > 10*time.Second {
		t.Fatal("the supersession probe must give up at sourceLookupTimeout")
	}
}

// A replayed version the source rewrote in place must not wait out the
// missing-chunk grace period: the live entry no longer lists the chunk, so the
// loop stops on the first 404.
func TestFetchAndWriteStopsWhenSourceDroppedChunk(t *testing.T) {
	prevRetryWaitTime := util.RetryWaitTime
	util.RetryWaitTime = 100 * time.Millisecond
	t.Cleanup(func() { util.RetryWaitTime = prevRetryWaitTime })

	gone := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "not found", http.StatusNotFound)
	}))
	defer gone.Close()

	live := &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{Mtime: 5},
		Chunks:     []*filer_pb.FileChunk{{FileId: "5617,02def", Size: 10}},
	}
	filerSrc := startSourceFilerWithEntry(t, live, strings.TrimPrefix(gone.URL, "http://"), "5617")

	fs := &FilerSink{
		filerSource: filerSrc,
		dir:         "/dst",
		executor:    util.NewLimitedConcurrentExecutor(1),
	}
	fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))

	done := make(chan error, 1)
	go func() {
		_, fetchErr := fs.fetchAndWrite(&filer_pb.FileChunk{FileId: "5617,01abc", Size: 10},
			"/dst/x.bin", entryWithMtimeNs(5*int64(time.Second)), "")
		done <- fetchErr
	}()

	select {
	case fetchErr := <-done:
		if !errors.Is(fetchErr, util_http.ErrNotFound) {
			t.Fatalf("expected the 404 to propagate, got %v", fetchErr)
		}
		if errors.Is(fetchErr, errSourceChunkMissing) {
			t.Fatalf("an obsolete version must not wait for the give-up gate: %v", fetchErr)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("fetchAndWrite kept retrying a chunk the live entry no longer lists")
	}
}

// Mtime order says nothing about which version is current: a client that
// preserves timestamps (cp -p, rsync -a, tar) rewrites a file and then stamps
// it with an older mtime, so the live entry reads older than the replay whose
// chunk it no longer lists. The missing chunk is still gone for good.
func TestFetchAndWriteStopsWhenOlderLiveEntryDroppedChunk(t *testing.T) {
	prevRetryWaitTime := util.RetryWaitTime
	util.RetryWaitTime = 100 * time.Millisecond
	t.Cleanup(func() { util.RetryWaitTime = prevRetryWaitTime })

	gone := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "not found", http.StatusNotFound)
	}))
	defer gone.Close()

	live := &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{Mtime: 4},
		Chunks:     []*filer_pb.FileChunk{{FileId: "5617,02def", Size: 10}},
	}
	filerSrc := startSourceFilerWithEntry(t, live, strings.TrimPrefix(gone.URL, "http://"), "5617")

	fs := &FilerSink{
		filerSource: filerSrc,
		dir:         "/dst",
		executor:    util.NewLimitedConcurrentExecutor(1),
	}
	fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))

	done := make(chan error, 1)
	go func() {
		_, fetchErr := fs.fetchAndWrite(&filer_pb.FileChunk{FileId: "5617,01abc", Size: 10},
			"/dst/x.bin", entryWithMtimeNs(5*int64(time.Second)), "")
		done <- fetchErr
	}()

	select {
	case fetchErr := <-done:
		if !errors.Is(fetchErr, util_http.ErrNotFound) {
			t.Fatalf("expected the 404 to propagate, got %v", fetchErr)
		}
		if errors.Is(fetchErr, errSourceChunkMissing) {
			t.Fatalf("an obsolete version must not wait for the give-up gate: %v", fetchErr)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("fetchAndWrite kept retrying a chunk the live entry no longer lists")
	}
}

// A missing needle that lives inside a manifest is judged by whether the live
// entry still lists the manifest, not the child: the manifest id is the
// identity of its contents, so a live entry that kept it still needs the child.
// The child must keep retrying under the gate — its error must come back marked
// permanent by the clock, not returned raw by the dropped-chunk check.
func TestFetchAndWriteManifestChildKeepsRetrying(t *testing.T) {
	prevRetryWaitTime, prevGrace := util.RetryWaitTime, confirmedChunkMissingGrace
	util.RetryWaitTime = 100 * time.Millisecond
	confirmedChunkMissingGrace = 500 * time.Millisecond
	t.Cleanup(func() {
		util.RetryWaitTime, confirmedChunkMissingGrace = prevRetryWaitTime, prevGrace
	})

	gone := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "not found", http.StatusNotFound)
	}))
	defer gone.Close()

	live := &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{Mtime: 5},
		Chunks:     []*filer_pb.FileChunk{{FileId: "5617,09fed", Size: 10}},
	}
	filerSrc := startSourceFilerWithEntry(t, live, strings.TrimPrefix(gone.URL, "http://"), "5617")

	fs := &FilerSink{
		filerSource: filerSrc,
		dir:         "/dst",
		executor:    util.NewLimitedConcurrentExecutor(1),
	}
	fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))

	done := make(chan error, 1)
	go func() {
		_, fetchErr := fs.fetchAndWrite(&filer_pb.FileChunk{FileId: "5617,01abc", Size: 10},
			"/dst/x.bin", live, "5617,09fed")
		done <- fetchErr
	}()

	select {
	case fetchErr := <-done:
		if !errors.Is(fetchErr, errSourceChunkMissing) {
			t.Fatalf("a child of a still-listed manifest must expire via the gate, got %v", fetchErr)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("a still-listed manifest's missing child must not retry past the gate")
	}
}

// A transient read error must not keep retrying a version the source has
// since committed over, even when the later version carries an older mtime.
func TestFetchAndWriteStopsOnTransientErrorWhenCommittedOver(t *testing.T) {
	refused, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	refusedAddr := refused.Addr().String()
	refused.Close()

	live, replayed := committedOverWithOlderMtime()
	fs := &FilerSink{
		filerSource: startSourceFilerWithEntry(t, live, refusedAddr, "5617"),
		dir:         "/dst",
		executor:    util.NewLimitedConcurrentExecutor(1),
	}
	fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))

	done := make(chan error, 1)
	go func() {
		_, fetchErr := fs.fetchAndWrite(replayed.Chunks[0], "/dst/x.bin", replayed, "")
		done <- fetchErr
	}()

	select {
	case fetchErr := <-done:
		if fetchErr == nil {
			t.Fatal("a read against a refused volume server cannot succeed")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("fetchAndWrite kept retrying a version the source committed over")
	}
}

// The resolve gate stops on the same supersession check, and like it ignores a
// live lookup that lags the replay: an entry committed earlier proves nothing,
// even with a newer mtime or without the replayed manifest.
func TestManifestResolveRetryGateOrdersByCommit(t *testing.T) {
	transient := errors.New("dial tcp: connection refused")
	live, replayed := committedOverWithOlderMtime()
	manifestId := replayed.Chunks[0].GetFileIdString()

	fs := &FilerSink{filerSource: startSourceFilerWithEntry(t, live, ""), dir: "/dst"}
	gate := fs.manifestResolveRetryGate("/dst/x.bin", replayed, manifestId, fs.newMissingSourceChunkGate(manifestId))
	if gate(transient) {
		t.Fatal("a transient resolve error must not keep retrying a version the source committed over")
	}

	lagging := &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{Mtime: 6},
		Chunks:     []*filer_pb.FileChunk{{FileId: "5617,00aaa", Size: 10}},
		CommitTsNs: 50,
	}
	fs = &FilerSink{filerSource: startSourceFilerWithEntry(t, lagging, ""), dir: "/dst"}
	gate = fs.manifestResolveRetryGate("/dst/x.bin", replayed, manifestId, fs.newMissingSourceChunkGate(manifestId))
	if !gate(transient) {
		t.Fatal("a live lookup committed before the replay must not stop its retries")
	}

	volumeGone := fmt.Errorf("LookupFileId locate volume id 5617: %w", source.ErrVolumeNotFound)
	gate = fs.manifestResolveRetryGate("/dst/x.bin", replayed, manifestId, fs.newMissingSourceChunkGate(manifestId))
	if !gate(volumeGone) {
		t.Fatal("a live lookup committed before the replay must not cut a missing volume's wait short")
	}
}

// A replicate failure on a version the source has moved past is skipped: the
// later event carries the current content. The error here is transient, not a
// missing chunk, so only the supersession check can turn it into a skip.
func TestOnReplicateChunkErrorSkipsSupersededVersion(t *testing.T) {
	transient := errors.New("copy 5617,01abc: dial tcp: connection refused")
	live, replayed := committedOverWithOlderMtime()

	t.Run("source entry gone", func(t *testing.T) {
		fs := &FilerSink{filerSource: startSourceFilerServer(t, &sourceFilerServer{
			lookupFn: func(dir, name string) (*filer_pb.Entry, error) {
				return nil, filer_pb.ErrNotFound
			},
		}), dir: "/dst"}
		if err := fs.onReplicateChunkError("/dst/x.bin", replayed, transient); err != nil {
			t.Fatalf("a deleted source entry must skip the replay, got %v", err)
		}
	})

	t.Run("committed over with an older mtime", func(t *testing.T) {
		fs := &FilerSink{filerSource: startSourceFilerWithEntry(t, live, ""), dir: "/dst"}
		if err := fs.onReplicateChunkError("/dst/x.bin", replayed, transient); err != nil {
			t.Fatalf("a later commit that dropped the replayed chunks must skip the replay, got %v", err)
		}
	})

	t.Run("source unchanged", func(t *testing.T) {
		fs := &FilerSink{filerSource: startSourceFilerWithEntry(t, replayed, ""), dir: "/dst"}
		if err := fs.onReplicateChunkError("/dst/x.bin", replayed, transient); !errors.Is(err, transient) {
			t.Fatalf("a failure on the current version must propagate, got %v", err)
		}
	})
}

func committedOverWithOlderMtime() (live, replayed *filer_pb.Entry) {
	live = &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{Mtime: 4},
		Chunks:     []*filer_pb.FileChunk{{FileId: "5617,02def", Size: 10}},
		CommitTsNs: 200,
	}
	replayed = &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{Mtime: 5},
		Chunks:     []*filer_pb.FileChunk{{FileId: "5617,01abc", Size: 10}},
		CommitTsNs: 100,
	}
	return live, replayed
}

// A peer filer's event can reach the sink before the source store applies it,
// so the live lookup returns the version the replay replaces, which never
// listed the replay's chunk. That lagging entry cannot prove the chunk dropped:
// the 404 must be waited out like any other, not cut short.
func TestFetchAndWriteLaggingLookupKeepsRetrying(t *testing.T) {
	prevRetryWaitTime, prevGrace := util.RetryWaitTime, confirmedChunkMissingGrace
	util.RetryWaitTime = 100 * time.Millisecond
	confirmedChunkMissingGrace = 500 * time.Millisecond
	t.Cleanup(func() {
		util.RetryWaitTime, confirmedChunkMissingGrace = prevRetryWaitTime, prevGrace
	})

	gone := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "not found", http.StatusNotFound)
	}))
	defer gone.Close()

	lagging := &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{Mtime: 4},
		Chunks:     []*filer_pb.FileChunk{{FileId: "5617,00aaa", Size: 10}},
		CommitTsNs: 50,
	}
	_, replayed := committedOverWithOlderMtime()
	fs := &FilerSink{
		filerSource: startSourceFilerWithEntry(t, lagging, strings.TrimPrefix(gone.URL, "http://"), "5617"),
		dir:         "/dst",
		executor:    util.NewLimitedConcurrentExecutor(1),
	}
	fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))

	done := make(chan error, 1)
	go func() {
		_, fetchErr := fs.fetchAndWrite(replayed.Chunks[0], "/dst/x.bin", replayed, "")
		done <- fetchErr
	}()

	select {
	case fetchErr := <-done:
		if !errors.Is(fetchErr, errSourceChunkMissing) {
			t.Fatalf("a lagging live lookup must not cut the missing-chunk wait short, got %v", fetchErr)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the missing chunk must still expire via the gate")
	}
}

// A replayed version whose source entry is gone must not cost a single chunk
// read or destination write: on a busy directory every skipped fetch is one
// that would have 404'd or, worse, uploaded bytes a later event replaces.
func TestCreateEntrySkipsSupersededVersion(t *testing.T) {
	var volumeLookups atomic.Int32
	filerSrc := startSourceFilerServer(t, &sourceFilerServer{
		lookupFn: func(dir, name string) (*filer_pb.Entry, error) {
			return nil, filer_pb.ErrNotFound
		},
		volumeLookups: &volumeLookups,
	})
	dst, dstAddr := startRecordingFiler(t, nil)

	fs := &FilerSink{
		filerSource:    filerSrc,
		dir:            "/dst",
		grpcAddress:    dstAddr,
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		executor:       util.NewLimitedConcurrentExecutor(1),
	}
	fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))

	replayed := &filer_pb.Entry{
		Name:       "x.bin",
		Attributes: &filer_pb.FuseAttributes{Mtime: 5},
		Chunks:     []*filer_pb.FileChunk{{FileId: "5617,01abc", Size: 10}},
	}
	if err := fs.CreateEntry("/dst/x.bin", replayed, nil); err != nil {
		t.Fatalf("superseded replay should be skipped, not fail: %v", err)
	}
	if dst.creates.Load() != 0 {
		t.Fatal("a superseded version must not be committed to the destination")
	}
	if volumeLookups.Load() != 0 {
		t.Fatal("a superseded version must not fetch any chunks")
	}
}

// The same skip must not fire while the live source still matches the replayed
// version: replication proceeds and the chunk fetch is attempted.
func TestCreateEntryReplicatesCurrentVersion(t *testing.T) {
	var volumeLookups atomic.Int32
	replayed := &filer_pb.Entry{
		Name:       "x.bin",
		Attributes: &filer_pb.FuseAttributes{Mtime: 5},
		Chunks:     []*filer_pb.FileChunk{{FileId: "5617,01abc", Size: 10}},
	}
	filerSrc := startSourceFilerServer(t, &sourceFilerServer{entry: replayed, volumeLookups: &volumeLookups})
	dst, dstAddr := startRecordingFiler(t, nil)

	fs := &FilerSink{
		filerSource:    filerSrc,
		dir:            "/dst",
		grpcAddress:    dstAddr,
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		executor:       util.NewLimitedConcurrentExecutor(1),
	}
	fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))

	// The source has no volume to serve the chunk, so replication fails — the
	// point is that it was attempted, not skipped as stale. A short grace lets
	// the give-up path return instead of holding the test for the full wait.
	prevGrace := sourceRecoveryGrace
	sourceRecoveryGrace = 200 * time.Millisecond
	t.Cleanup(func() { sourceRecoveryGrace = prevGrace })

	if err := fs.CreateEntry("/dst/x.bin", replayed, nil); err == nil {
		t.Fatal("replication of a chunk the source cannot serve must fail")
	}
	if volumeLookups.Load() == 0 {
		t.Fatal("a version the source still serves must be replicated, not skipped")
	}
	if dst.creates.Load() != 0 {
		t.Fatal("no destination write is expected while chunks cannot be fetched")
	}
}

// UpdateEntry takes the same pre-flight skip: a replayed version whose source
// entry is gone must not re-replicate or update the destination.
func TestUpdateEntrySkipsSupersededVersion(t *testing.T) {
	var volumeLookups atomic.Int32
	existing := &filer_pb.Entry{
		Name:       "x.bin",
		Attributes: &filer_pb.FuseAttributes{Mtime: 4},
		Chunks:     []*filer_pb.FileChunk{{FileId: "5617,00aaa", Size: 10}},
	}
	filerSrc := startSourceFilerServer(t, &sourceFilerServer{
		lookupFn: func(dir, name string) (*filer_pb.Entry, error) {
			return nil, filer_pb.ErrNotFound
		},
		volumeLookups: &volumeLookups,
	})
	dst, dstAddr := startRecordingFiler(t, existing)

	fs := &FilerSink{
		filerSource:    filerSrc,
		dir:            "/dst",
		grpcAddress:    dstAddr,
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		executor:       util.NewLimitedConcurrentExecutor(1),
	}
	fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))

	replayed := &filer_pb.Entry{
		Name:       "x.bin",
		Attributes: &filer_pb.FuseAttributes{Mtime: 5},
		Chunks:     []*filer_pb.FileChunk{{FileId: "5617,01abc", Size: 10}},
	}
	found, err := fs.UpdateEntry("/dst/x.bin", existing, "", replayed, true, nil)
	if err != nil {
		t.Fatalf("superseded replay should be skipped, not fail: %v", err)
	}
	if !found {
		t.Fatal("the existing entry was looked up; foundExistingEntry must report it")
	}
	if dst.updates.Load() != 0 {
		t.Fatal("a superseded version must not be committed to the destination")
	}
	if volumeLookups.Load() != 0 {
		t.Fatal("a superseded version must not fetch any chunks")
	}
}

// A superseded replay is replaced by the live version the source reports: the
// superseding event may never be delivered to this sink, so the live content
// must be committed now — still without fetching the replayed chunks.
func TestCreateEntrySyncsLiveVersion(t *testing.T) {
	var volumeLookups atomic.Int32
	live := &filer_pb.Entry{
		Name:       "x.bin",
		Attributes: &filer_pb.FuseAttributes{Mtime: 6},
		Content:    []byte("live"),
	}
	filerSrc := startSourceFilerServer(t, &sourceFilerServer{entry: live, volumeLookups: &volumeLookups})
	dst, dstAddr := startRecordingFiler(t, nil)

	fs := &FilerSink{
		filerSource:    filerSrc,
		dir:            "/dst",
		grpcAddress:    dstAddr,
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		executor:       util.NewLimitedConcurrentExecutor(1),
	}
	fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))

	replayed := &filer_pb.Entry{
		Name:       "x.bin",
		Attributes: &filer_pb.FuseAttributes{Mtime: 5},
		Chunks:     []*filer_pb.FileChunk{{FileId: "5617,01abc", Size: 10}},
	}
	if err := fs.CreateEntry("/dst/x.bin", replayed, nil); err != nil {
		t.Fatalf("syncing the live version should succeed: %v", err)
	}
	if dst.creates.Load() != 1 {
		t.Fatal("the live version must be committed to the destination")
	}
	created := dst.lastCreate.Load()
	if created == nil || string(created.GetContent()) != "live" || created.GetAttributes().GetMtime() != 6 {
		t.Fatalf("the destination must get the live version, got %+v", created)
	}
	if volumeLookups.Load() != 0 {
		t.Fatal("the superseded version's chunks must not be fetched")
	}
}

// UpdateEntry applies the same substitution: a superseded replay commits the
// live source version through the normal update path.
func TestUpdateEntrySyncsLiveVersion(t *testing.T) {
	existing := &filer_pb.Entry{
		Name:       "x.bin",
		Attributes: &filer_pb.FuseAttributes{Mtime: 4},
		Chunks:     []*filer_pb.FileChunk{{FileId: "4,00aaa", SourceFileId: "5617,00aaa", Size: 10}},
	}
	oldEntry := &filer_pb.Entry{
		Name:       "x.bin",
		Attributes: &filer_pb.FuseAttributes{Mtime: 4},
		Chunks:     []*filer_pb.FileChunk{{FileId: "5617,00aaa", Size: 10}},
	}
	live := &filer_pb.Entry{
		Name:       "x.bin",
		Attributes: &filer_pb.FuseAttributes{Mtime: 6},
		Content:    []byte("live"),
	}
	filerSrc := startSourceFilerServer(t, &sourceFilerServer{entry: live})
	dst, dstAddr := startRecordingFiler(t, existing)

	fs := &FilerSink{
		filerSource:    filerSrc,
		dir:            "/dst",
		grpcAddress:    dstAddr,
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		executor:       util.NewLimitedConcurrentExecutor(1),
	}
	fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))

	replayed := &filer_pb.Entry{
		Name:       "x.bin",
		Attributes: &filer_pb.FuseAttributes{Mtime: 5},
		Chunks:     []*filer_pb.FileChunk{{FileId: "5617,01abc", Size: 10}},
	}
	found, err := fs.UpdateEntry("/dst/x.bin", oldEntry, "", replayed, true, nil)
	if err != nil {
		t.Fatalf("syncing the live version should succeed: %v", err)
	}
	if !found {
		t.Fatal("the existing entry was looked up; foundExistingEntry must report it")
	}
	if dst.updates.Load() != 1 {
		t.Fatal("the live version must be committed to the destination")
	}
	updated := dst.lastUpdate.Load()
	if updated == nil || string(updated.GetContent()) != "live" || updated.GetAttributes().GetMtime() != 6 {
		t.Fatalf("the destination must get the live version, got %+v", updated)
	}
}

// A timestamp-preserving rewrite leaves the live source older than the replay
// whose chunks it dropped, and older than a destination that already took an
// earlier version. The destination must still converge on the live version
// instead of fetching chunks the source vacuumed or keeping its newer-stamped
// stale bytes.
func TestUpdateEntrySyncsOlderLiveVersion(t *testing.T) {
	var volumeLookups atomic.Int32
	existing := &filer_pb.Entry{
		Name:       "x.bin",
		Attributes: &filer_pb.FuseAttributes{Mtime: 5},
		Chunks:     []*filer_pb.FileChunk{{FileId: "4,00aaa", SourceFileId: "5617,00aaa", Size: 10}},
	}
	oldEntry := &filer_pb.Entry{
		Name:       "x.bin",
		Attributes: &filer_pb.FuseAttributes{Mtime: 5},
		Chunks:     []*filer_pb.FileChunk{{FileId: "5617,00aaa", Size: 10}},
	}
	live := &filer_pb.Entry{
		Name:       "x.bin",
		Attributes: &filer_pb.FuseAttributes{Mtime: 4},
		Content:    []byte("live"),
	}
	filerSrc := startSourceFilerServer(t, &sourceFilerServer{entry: live, volumeLookups: &volumeLookups})
	dst, dstAddr := startRecordingFiler(t, existing)

	fs := &FilerSink{
		filerSource:    filerSrc,
		dir:            "/dst",
		grpcAddress:    dstAddr,
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		executor:       util.NewLimitedConcurrentExecutor(1),
	}
	fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))

	replayed := &filer_pb.Entry{
		Name:       "x.bin",
		Attributes: &filer_pb.FuseAttributes{Mtime: 6},
		Chunks:     []*filer_pb.FileChunk{{FileId: "5617,01abc", Size: 10}},
	}
	if _, err := fs.UpdateEntry("/dst/x.bin", oldEntry, "", replayed, true, nil); err != nil {
		t.Fatalf("syncing the live version should succeed: %v", err)
	}
	if dst.updates.Load() != 1 {
		t.Fatal("the live version must be committed to the destination")
	}
	updated := dst.lastUpdate.Load()
	if updated == nil || string(updated.GetContent()) != "live" || updated.GetAttributes().GetMtime() != 4 {
		t.Fatalf("the destination must get the live version, got %+v", updated)
	}
	if volumeLookups.Load() != 0 {
		t.Fatal("the superseded version's chunks must not be fetched")
	}
}

// A peer filer's event reaches subscribers before the local store applies it,
// so the live lookup can still return the version the replay replaces. That
// lagging entry was committed earlier and must not be synced over the replay.
func TestUpdateEntryAppliesReplayAheadOfLiveLookup(t *testing.T) {
	var volumeLookups atomic.Int32
	existing := &filer_pb.Entry{
		Name:       "x.bin",
		Attributes: &filer_pb.FuseAttributes{Mtime: 5},
		Chunks:     []*filer_pb.FileChunk{{FileId: "4,00aaa", SourceFileId: "5617,00aaa", Size: 10}},
	}
	oldEntry := &filer_pb.Entry{
		Name:       "x.bin",
		Attributes: &filer_pb.FuseAttributes{Mtime: 5},
		Chunks:     []*filer_pb.FileChunk{{FileId: "5617,00aaa", Size: 10}},
		CommitTsNs: 5,
	}
	filerSrc := startSourceFilerServer(t, &sourceFilerServer{entry: oldEntry, volumeLookups: &volumeLookups})
	dst, dstAddr := startRecordingFiler(t, existing)

	fs := &FilerSink{
		filerSource:    filerSrc,
		dir:            "/dst",
		grpcAddress:    dstAddr,
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		executor:       util.NewLimitedConcurrentExecutor(1),
	}
	fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))

	replayed := &filer_pb.Entry{
		Name:       "x.bin",
		Attributes: &filer_pb.FuseAttributes{Mtime: 6},
		Content:    []byte("new"),
		CommitTsNs: 10,
	}
	if _, err := fs.UpdateEntry("/dst/x.bin", oldEntry, "", replayed, true, nil); err != nil {
		t.Fatalf("applying the replay should succeed: %v", err)
	}
	updated := dst.lastUpdate.Load()
	if updated == nil || string(updated.GetContent()) != "new" || len(updated.GetChunks()) != 0 {
		t.Fatalf("the destination must get the replayed version, got %+v", updated)
	}
	if volumeLookups.Load() != 0 {
		t.Fatal("the lagging live entry's chunks must not be fetched")
	}
}

// Once the destination already holds the live version, the same stale replay
// must not re-replicate it.
func TestUpdateEntryKeepsDestinationHoldingLiveVersion(t *testing.T) {
	live := &filer_pb.Entry{
		Name:       "x.bin",
		Attributes: &filer_pb.FuseAttributes{Mtime: 4},
		Content:    []byte("live"),
	}
	filerSrc := startSourceFilerServer(t, &sourceFilerServer{entry: live})
	dst, dstAddr := startRecordingFiler(t, live)

	fs := &FilerSink{
		filerSource:    filerSrc,
		dir:            "/dst",
		grpcAddress:    dstAddr,
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		executor:       util.NewLimitedConcurrentExecutor(1),
	}
	fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))

	oldEntry := &filer_pb.Entry{
		Name:       "x.bin",
		Attributes: &filer_pb.FuseAttributes{Mtime: 3},
		Chunks:     []*filer_pb.FileChunk{{FileId: "5617,00aaa", Size: 10}},
	}
	replayed := &filer_pb.Entry{
		Name:       "x.bin",
		Attributes: &filer_pb.FuseAttributes{Mtime: 5},
		Chunks:     []*filer_pb.FileChunk{{FileId: "5617,01abc", Size: 10}},
	}
	if _, err := fs.UpdateEntry("/dst/x.bin", oldEntry, "", replayed, true, nil); err != nil {
		t.Fatalf("a destination holding the live version should be left alone: %v", err)
	}
	if dst.updates.Load() != 0 {
		t.Fatal("a destination already holding the live version must not be rewritten")
	}
}

// A mount rewrite that keeps the source file's time lands as a resize stamped
// now, then the data stamped with the older time. The destination holds the
// resize, so the data event is its successor and must be committed.
func TestUpdateEntryAppliesSuccessorThatSetsMtimeBack(t *testing.T) {
	resized := &filer_pb.Entry{
		Name:       "x.bin",
		Attributes: &filer_pb.FuseAttributes{Mtime: 300, FileSize: 4},
	}
	written := &filer_pb.Entry{
		Name:       "x.bin",
		Attributes: &filer_pb.FuseAttributes{Mtime: 100, FileSize: 4},
		Content:    []byte("data"),
	}
	filerSrc := startSourceFilerServer(t, &sourceFilerServer{entry: written})
	dst, dstAddr := startRecordingFiler(t, resized)

	fs := &FilerSink{
		filerSource:    filerSrc,
		dir:            "/dst",
		grpcAddress:    dstAddr,
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		executor:       util.NewLimitedConcurrentExecutor(1),
	}
	fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))

	if _, err := fs.UpdateEntry("/dst/x.bin", resized, "", written, true, nil); err != nil {
		t.Fatalf("applying the successor should succeed: %v", err)
	}
	updated := dst.lastUpdate.Load()
	if updated == nil || string(updated.GetContent()) != "data" || updated.GetAttributes().GetMtime() != 100 {
		t.Fatalf("the destination must get the written version, got %+v", updated)
	}
}

// A truncate shortens a chunk and keeps its file id: the destination's copy of
// the chunk must end where the source's does, without copying it again.
func TestUpdateEntryShortensTruncatedChunk(t *testing.T) {
	entry := func(mtime int64, size uint64, chunks ...*filer_pb.FileChunk) *filer_pb.Entry {
		return &filer_pb.Entry{Name: "x.bin", Attributes: &filer_pb.FuseAttributes{Mtime: mtime, FileSize: size}, Chunks: chunks}
	}
	before := entry(100, 20, &filer_pb.FileChunk{FileId: "5,0b1", Size: 10}, &filer_pb.FileChunk{FileId: "5,0b2", Offset: 10, Size: 10})
	after := entry(200, 13, &filer_pb.FileChunk{FileId: "5,0b1", Size: 10}, &filer_pb.FileChunk{FileId: "5,0b2", Offset: 10, Size: 3})
	existing := entry(100, 20, &filer_pb.FileChunk{FileId: "7,0c1", SourceFileId: "5,0b1", Size: 10}, &filer_pb.FileChunk{FileId: "7,0c2", SourceFileId: "5,0b2", Offset: 10, Size: 10})
	filerSrc := startSourceFilerServer(t, &sourceFilerServer{entry: after})
	dst, dstAddr := startRecordingFiler(t, existing)
	fs := &FilerSink{
		filerSource:    filerSrc,
		dir:            "/dst",
		grpcAddress:    dstAddr,
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		executor:       util.NewLimitedConcurrentExecutor(1),
	}
	fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))

	if _, err := fs.UpdateEntry("/dst/x.bin", before, "", after, true, nil); err != nil {
		t.Fatalf("applying the truncate should succeed: %v", err)
	}
	updated := dst.lastUpdate.Load()
	if updated == nil || len(updated.GetChunks()) != 2 {
		t.Fatalf("the destination must keep both chunks, got %+v", updated)
	}
	if first, second := updated.GetChunks()[0], updated.GetChunks()[1]; first.Size != 10 || second.Size != 3 || second.FileId != "7,0c2" {
		t.Fatalf("chunk sizes %d and %d (%s), want 10 and 3 of the copies held", first.Size, second.Size, second.FileId)
	}
}

// In two-way sync the truncate can come from the side holding the copy: the
// destination holds the original chunk the source's copy names.
func TestUpdateEntryShortensOriginalOfTruncatedCopy(t *testing.T) {
	entry := func(mtime int64, size uint64, chunks ...*filer_pb.FileChunk) *filer_pb.Entry {
		return &filer_pb.Entry{Name: "x.bin", Attributes: &filer_pb.FuseAttributes{Mtime: mtime, FileSize: size}, Chunks: chunks}
	}
	before := entry(100, 10, &filer_pb.FileChunk{FileId: "7,01637037d6", SourceFileId: "5,02637037d6", Size: 10})
	after := entry(200, 3, &filer_pb.FileChunk{FileId: "7,01637037d6", SourceFileId: "5,02637037d6", Size: 3})
	// the source's store hands events the ids in their serialized form
	filer_pb.BeforeEntrySerialization(before.Chunks)
	filer_pb.BeforeEntrySerialization(after.Chunks)
	existing := entry(100, 10, &filer_pb.FileChunk{FileId: "5,02637037d6", Size: 10})
	filerSrc := startSourceFilerServer(t, &sourceFilerServer{entry: after})
	dst, dstAddr := startRecordingFiler(t, existing)
	fs := &FilerSink{
		filerSource:    filerSrc,
		dir:            "/dst",
		grpcAddress:    dstAddr,
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		executor:       util.NewLimitedConcurrentExecutor(1),
	}
	fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))

	if _, err := fs.UpdateEntry("/dst/x.bin", before, "", after, true, nil); err != nil {
		t.Fatalf("applying the truncate should succeed: %v", err)
	}
	updated := dst.lastUpdate.Load()
	if updated == nil || len(updated.GetChunks()) != 1 || updated.GetChunks()[0].Size != 3 {
		t.Fatalf("the original chunk must end where the source's copy does, got %+v", updated)
	}
}

// A create that was superseded already brought the destination the newer
// version. The update that follows must not copy the same chunk a second time.
func TestUpdateEntryCopiesAHeldChunkOnce(t *testing.T) {
	packed := []*filer_pb.FileChunk{{FileId: "5,03637037d6", Offset: 10, Size: 10}}
	filer_pb.BeforeEntrySerialization(packed)
	manifest, err := proto.Marshal(&filer_pb.FileChunkManifest{Chunks: packed})
	if err != nil {
		t.Fatal(err)
	}
	// every read answers with the manifest, so copying a data chunk fails on its size
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write(manifest) }))
	defer volume.Close()

	first := &filer_pb.FileChunk{FileId: "5,01637037d6", Size: 10}
	for name, added := range map[string]*filer_pb.FileChunk{
		"data chunk": {FileId: "5,02637037d6", Offset: 10, Size: 10},
		"manifest":   {FileId: "6,03637037d6", Offset: 10, Size: 10, IsChunkManifest: true},
	} {
		t.Run(name, func(t *testing.T) {
			before := &filer_pb.Entry{Name: "x.bin", Attributes: &filer_pb.FuseAttributes{Mtime: 100}, Chunks: []*filer_pb.FileChunk{first}}
			after := &filer_pb.Entry{Name: "x.bin", Attributes: &filer_pb.FuseAttributes{Mtime: 200}, Chunks: []*filer_pb.FileChunk{first, added}}
			existing := &filer_pb.Entry{Name: "x.bin", Attributes: &filer_pb.FuseAttributes{Mtime: 200}, Chunks: []*filer_pb.FileChunk{
				{FileId: "7,0c1", SourceFileId: first.FileId, Size: 10},
				{FileId: "7,0c2", SourceFileId: added.FileId, Offset: 10, Size: 10, IsChunkManifest: added.IsChunkManifest},
			}}
			dst, dstAddr := startRecordingFiler(t, existing)
			fs := &FilerSink{
				filerSource:    startSourceFilerWithEntry(t, after, strings.TrimPrefix(volume.URL, "http://"), "5", "6"),
				dir:            "/dst",
				grpcAddress:    dstAddr,
				grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
				executor:       util.NewLimitedConcurrentExecutor(1),
			}
			fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))

			if _, err := fs.UpdateEntry("/dst/x.bin", before, "", after, true, nil); err != nil {
				t.Fatalf("UpdateEntry: %v", err)
			}
			if updated := dst.lastUpdate.Load(); updated == nil || len(updated.GetChunks()) != 2 {
				t.Fatalf("the destination must keep its two copies, got %+v", updated.GetChunks())
			}
		})
	}
}

func TestCompareChunksKeepsIncomingManifestVolumeError(t *testing.T) {
	incoming := &filer_pb.Entry{Chunks: []*filer_pb.FileChunk{
		{FileId: "6,03637037d6", Size: 20, IsChunkManifest: true},
	}}
	lookup := func(context.Context, string) ([]string, error) {
		return nil, source.ErrVolumeNotFound
	}
	for name, old := range map[string]*filer_pb.Entry{
		"only the incoming entry has it": {},
		"both entries have it":           incoming,
	} {
		t.Run(name, func(t *testing.T) {
			_, _, err := (&FilerSink{}).compareChunks(context.Background(), lookup, nil, old, incoming)
			if !errors.Is(err, source.ErrVolumeNotFound) || errors.Is(err, errOldManifestVolumeNotFound) {
				t.Fatalf("missing incoming volume must remain a retryable lookup error, got %v", err)
			}
		})
	}
}

func TestCompareChunksClearsWaitOfOldManifestWhenIncomingFails(t *testing.T) {
	packed := []*filer_pb.FileChunk{{FileId: "5,01637037d6", Size: 20}}
	filer_pb.BeforeEntrySerialization(packed)
	manifest, err := proto.Marshal(&filer_pb.FileChunkManifest{Chunks: packed})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write(manifest) }))
	defer server.Close()
	lookup := func(ctx context.Context, fileId string) ([]string, error) {
		if strings.HasPrefix(fileId, "6,") {
			return []string{server.URL + "/" + fileId}, nil
		}
		return nil, source.ErrVolumeNotFound
	}

	fs := &FilerSink{}
	expired := time.Now().Add(-2 * sourceRecoveryGrace)
	fs.missingVolumes.Store("6", expired)
	fs.missingNeedles.Store("6,03637037d6", expired)
	old := &filer_pb.Entry{Chunks: []*filer_pb.FileChunk{{FileId: "6,03637037d6", Size: 20, IsChunkManifest: true}}}
	incoming := &filer_pb.Entry{Chunks: []*filer_pb.FileChunk{{FileId: "7,04637037d6", Size: 20, IsChunkManifest: true}}}
	if _, _, err := fs.compareChunks(context.Background(), lookup, nil, old, incoming); !errors.Is(err, source.ErrVolumeNotFound) {
		t.Fatalf("the incoming manifest has no volume, got %v", err)
	}
	_, volumeWaits := fs.missingVolumes.Load("6")
	_, needleWaits := fs.missingNeedles.Load("6,03637037d6")
	if volumeWaits || needleWaits {
		t.Error("the old manifest was read, so its waits must end even though the incoming one failed")
	}
}

func TestCompareChunksClearsWaitOfVolumeLocatedBeforeAFailure(t *testing.T) {
	child := []*filer_pb.FileChunk{{FileId: "5,01637037d6", Size: 20, IsChunkManifest: true}}
	filer_pb.BeforeEntrySerialization(child)
	parent, err := proto.Marshal(&filer_pb.FileChunkManifest{Chunks: child})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write(parent) }))
	defer server.Close()

	located := &filer_pb.FileChunk{FileId: "6,03637037d6", Size: 20, IsChunkManifest: true}
	for name, chunks := range map[string][]*filer_pb.FileChunk{
		"its child manifest fails": {located},
		"a sibling manifest fails": {located, {FileId: "5,02637037d6", Offset: 20, Size: 20, IsChunkManifest: true}},
	} {
		t.Run(name, func(t *testing.T) {
			var once sync.Once
			found := make(chan struct{})
			lookup := func(ctx context.Context, fileId string) ([]string, error) {
				if strings.HasPrefix(fileId, "6,") {
					once.Do(func() { close(found) })
					return []string{server.URL + "/" + fileId}, nil
				}
				select { // fail after volume 6 is located, as a slower lookup would
				case <-found:
				case <-time.After(5 * time.Second):
				}
				return nil, source.ErrVolumeNotFound
			}

			fs := &FilerSink{}
			expired := time.Now().Add(-2 * sourceRecoveryGrace)
			fs.missingVolumes.Store("6", expired)
			fs.missingVolumes.Store("5", expired)
			old := &filer_pb.Entry{Chunks: chunks}
			incoming := &filer_pb.Entry{Chunks: []*filer_pb.FileChunk{{FileId: "7,04637037d6", Size: 20}}}
			if _, _, err := fs.compareChunks(context.Background(), lookup, nil, old, incoming); !errors.Is(err, errOldManifestVolumeNotFound) {
				t.Fatalf("an old manifest has no volume, got %v", err)
			}
			if _, found := fs.missingVolumes.Load("6"); found {
				t.Error("volume 6 was located, so its wait must end even though the resolution failed")
			}
			if _, found := fs.missingVolumes.Load("5"); !found {
				t.Error("volume 5 has no location, so its wait must stay")
			}
		})
	}
}

// A truncate through a manifest leaves the chunks it held in its place. They
// are not new to the source, but the destination holds them only through its
// copy of the manifest, which goes away: they must be copied.
func TestCompareChunksCopiesChunksOfTruncatedManifest(t *testing.T) {
	held := []*filer_pb.FileChunk{{FileId: "5,01637037d6", Size: 10}, {FileId: "5,02637037d6", Offset: 10, Size: 10}}
	packed := make([]*filer_pb.FileChunk, len(held))
	for i := range packed {
		packed[i] = proto.Clone(held[i]).(*filer_pb.FileChunk)
	}
	filer_pb.BeforeEntrySerialization(packed)
	manifest, err := proto.Marshal(&filer_pb.FileChunkManifest{Chunks: packed})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write(manifest) }))
	defer server.Close()
	lookup := func(ctx context.Context, fileId string) ([]string, error) {
		return []string{server.URL + "/" + fileId}, nil
	}

	before := &filer_pb.Entry{Chunks: []*filer_pb.FileChunk{{FileId: "6,03637037d6", Size: 20, IsChunkManifest: true}}}
	after := &filer_pb.Entry{Chunks: []*filer_pb.FileChunk{held[0], {FileId: held[1].FileId, Offset: 10, Size: 3}}}
	deleted, added, err := (&FilerSink{}).compareChunks(context.Background(), lookup, nil, before, after)
	if err != nil {
		t.Fatal(err)
	}
	if len(deleted) != 1 || !deleted[0].IsChunkManifest {
		t.Errorf("deleted %v, want the manifest", deleted)
	}
	if len(added) != 2 || added[0].Size != 10 || added[1].Size != 3 {
		t.Errorf("to copy %v, want both chunks it held", added)
	}
}

// An append can fold a file's chunks into a manifest. The destination drops its
// flat copies and copies the manifest, which brings the new chunk with it.
func TestCompareChunksCopiesFoldedChunksWithTheirManifest(t *testing.T) {
	packed := []*filer_pb.FileChunk{{FileId: "5,01637037d6", Size: 10}, {FileId: "5,02637037d6", Offset: 10, Size: 10}}
	filer_pb.BeforeEntrySerialization(packed)
	manifest, err := proto.Marshal(&filer_pb.FileChunkManifest{Chunks: packed})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write(manifest) }))
	defer server.Close()
	lookup := func(ctx context.Context, fileId string) ([]string, error) {
		return []string{server.URL + "/" + fileId}, nil
	}

	before := &filer_pb.Entry{Chunks: []*filer_pb.FileChunk{{FileId: "5,01637037d6", Size: 10}}}
	after := &filer_pb.Entry{Chunks: []*filer_pb.FileChunk{{FileId: "6,03637037d6", Size: 20, IsChunkManifest: true}}}
	deleted, added, err := (&FilerSink{}).compareChunks(context.Background(), lookup, nil, before, after)
	if err != nil {
		t.Fatal(err)
	}
	if len(deleted) != 1 || deleted[0].FileId != "5,01637037d6" {
		t.Errorf("deleted %v, want the folded chunk", deleted)
	}
	if len(added) != 1 || !added[0].IsChunkManifest {
		t.Errorf("to copy %v, want only the manifest", added)
	}
}

// A rename carries whatever version the destination happened to hold. When the
// preceding content update was skipped — the source had already moved to the
// new name — the moved entry keeps the old bytes. MoveEntry must reconcile the
// moved entry with the event's snapshot, like an in-place update.
func TestMoveEntryReconcilesMovedContent(t *testing.T) {
	existing := &filer_pb.Entry{
		Name:       "x.bin",
		Attributes: &filer_pb.FuseAttributes{Mtime: 4},
		Chunks:     []*filer_pb.FileChunk{{FileId: "4,0v1d", SourceFileId: "5617,0v1", Size: 10}},
	}
	dst, dstAddr := startRecordingFiler(t, existing)

	live := &filer_pb.Entry{
		Name:       "y.bin",
		Attributes: &filer_pb.FuseAttributes{Mtime: 6},
		Content:    []byte("v2"),
	}
	filerSrc := startSourceFilerServer(t, &sourceFilerServer{
		lookupFn: func(dir, name string) (*filer_pb.Entry, error) {
			if name == "y.bin" {
				return live, nil
			}
			return nil, filer_pb.ErrNotFound
		},
	})

	fs := &FilerSink{
		filerSource:    filerSrc,
		dir:            "/dst",
		grpcAddress:    dstAddr,
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		executor:       util.NewLimitedConcurrentExecutor(1),
	}
	fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))

	oldEntry := &filer_pb.Entry{
		Name:       "x.bin",
		Attributes: &filer_pb.FuseAttributes{Mtime: 6},
		Content:    []byte("v2"),
	}
	newEntry := &filer_pb.Entry{
		Name:       "y.bin",
		Attributes: &filer_pb.FuseAttributes{Mtime: 6},
		Content:    []byte("v2"),
	}
	if err := fs.MoveEntry("/dst/x.bin", "/dst/y.bin", oldEntry, newEntry, nil); err != nil {
		t.Fatalf("move with reconcile should succeed: %v", err)
	}
	if dst.renames.Load() != 1 {
		t.Fatal("the entry must be relocated with the native rename")
	}
	if dst.updates.Load() != 1 {
		t.Fatal("the moved entry must be reconciled with the event's snapshot")
	}
	updated := dst.lastUpdate.Load()
	if updated == nil || string(updated.GetContent()) != "v2" || updated.GetAttributes().GetMtime() != 6 {
		t.Fatalf("the moved entry must carry the rename's content, got %+v", updated)
	}
}

// With the source's chunks read through its filer, its volume servers are out
// of reach: here they advertise an address only good on the source host. An
// update of a manifested file must resolve the manifests the same way, or the
// event fails on every replay and the sync never gets past it.
func TestUpdateEntryResolvesManifestThroughSourceFiler(t *testing.T) {
	prevRetryWaitTime := util.RetryWaitTime
	util.RetryWaitTime = 2 * time.Second // one retry; the loop needs more than its first wait to run
	t.Cleanup(func() { util.RetryWaitTime = prevRetryWaitTime })

	packed := []*filer_pb.FileChunk{{FileId: "5,01637037d6", Size: 10}, {FileId: "5,02637037d6", Offset: 10, Size: 10}}
	filer_pb.BeforeEntrySerialization(packed)
	manifest, err := proto.Marshal(&filer_pb.FileChunkManifest{Chunks: packed})
	if err != nil {
		t.Fatal(err)
	}
	var proxied atomic.Int32
	sourceHttp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxied.Add(1)
		w.Write(manifest)
	}))
	defer sourceHttp.Close()

	entry := func(mtime int64, chunk *filer_pb.FileChunk) *filer_pb.Entry {
		return &filer_pb.Entry{Name: "x.bin", Attributes: &filer_pb.FuseAttributes{Mtime: mtime, FileSize: 20}, Chunks: []*filer_pb.FileChunk{chunk}}
	}
	before := entry(100, &filer_pb.FileChunk{FileId: "6,03637037d6", Size: 20, IsChunkManifest: true})
	after := entry(200, &filer_pb.FileChunk{FileId: "6,03637037d6", Size: 20, IsChunkManifest: true})
	existing := entry(100, &filer_pb.FileChunk{FileId: "7,04637037d6", SourceFileId: "6,03637037d6", Size: 20, IsChunkManifest: true})

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, &sourceFilerServer{entry: after, volumeUrl: "127.0.0.1:1", resolvable: []string{"6"}})
	go server.Serve(listener)
	t.Cleanup(func() { server.Stop(); pb.InvalidateGrpcConnection(listener.Addr().String()) })
	filerSrc := &source.FilerSource{}
	if err := filerSrc.DoInitialize(strings.TrimPrefix(sourceHttp.URL, "http://"), listener.Addr().String(), "/src", true); err != nil {
		t.Fatal(err)
	}
	filerSrc.SetGrpcDialOption(grpc.WithTransportCredentials(insecure.NewCredentials()))
	var viaSourceClient atomic.Int32
	filerSrc.SetHttpClient(&util_http_client.HTTPClient{Client: &http.Client{Transport: sourceRoundTrip(func(r *http.Request) (*http.Response, error) {
		viaSourceClient.Add(1)
		return http.DefaultTransport.RoundTrip(r)
	})}})

	dst, dstAddr := startRecordingFiler(t, existing)
	fs := &FilerSink{
		filerSource:    filerSrc,
		dir:            "/dst",
		grpcAddress:    dstAddr,
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		executor:       util.NewLimitedConcurrentExecutor(1),
	}
	fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))
	fs.missingVolumes.Store("6", time.Now().Add(-2*sourceRecoveryGrace))
	fs.missingNeedles.Store("6,03637037d6", time.Now().Add(-2*sourceRecoveryGrace))

	if _, err := fs.UpdateEntry("/dst/x.bin", before, "", after, true, nil); err != nil {
		t.Fatalf("the manifest is readable through the source filer: %v", err)
	}
	if proxied.Load() == 0 {
		t.Error("the manifest was not read through the source filer")
	}
	if viaSourceClient.Load() != proxied.Load() {
		t.Errorf("%d of %d manifest reads used the source side's HTTP client", viaSourceClient.Load(), proxied.Load())
	}
	_, volumeWaits := fs.missingVolumes.Load("6")
	_, needleWaits := fs.missingNeedles.Load("6,03637037d6")
	if volumeWaits || needleWaits {
		t.Error("reading the manifest for the diff must end its missing waits")
	}
	updated := dst.lastUpdate.Load()
	if updated == nil || updated.Attributes.Mtime != 200 || len(updated.GetChunks()) != 1 || updated.GetChunks()[0].FileId != "7,04637037d6" {
		t.Fatalf("the destination must keep its copy and take the new attributes, got %+v", updated)
	}
}

type sourceRoundTrip func(*http.Request) (*http.Response, error)

func (f sourceRoundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// An update that replaced the old entry's manifests leaves them to be deleted at
// the source, so replaying it later finds them gone. The incoming entry is the
// live one and complete: copy it whole instead of failing on every replay.
func TestUpdateEntryCopiesWholeWhenOldManifestIsGone(t *testing.T) {
	t.Run("manifest returns HTTP 404", func(t *testing.T) {
		testUpdateEntryWithMissingOldManifest(t, []string{"6"})
	})
	t.Run("manifest volume has no location", func(t *testing.T) {
		testUpdateEntryWithMissingOldManifest(t, nil)
	})
}

func testUpdateEntryWithMissingOldManifest(t *testing.T, resolvableVolumeIDs []string) {
	t.Helper()
	prevRetryWaitTime := util.RetryWaitTime
	util.RetryWaitTime = 2 * time.Second // one retry; the loop needs more than its first wait to run
	t.Cleanup(func() { util.RetryWaitTime = prevRetryWaitTime })

	var proxied atomic.Int32
	sourceHttp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxied.Add(1)
		if strings.Contains(r.URL.RawQuery, "03637037d6") {
			http.NotFound(w, r)
			return
		}
		t.Errorf("unexpected read of %s", r.URL)
	}))
	defer sourceHttp.Close()

	entry := func(mtime int64, chunk *filer_pb.FileChunk) *filer_pb.Entry {
		return &filer_pb.Entry{Name: "x.bin", Attributes: &filer_pb.FuseAttributes{Mtime: mtime, FileSize: 20}, Chunks: []*filer_pb.FileChunk{chunk}}
	}
	before := entry(100, &filer_pb.FileChunk{FileId: "6,03637037d6", Size: 20, IsChunkManifest: true})
	after := entry(200, nil)
	after.Chunks, after.Content, after.Attributes.FileSize = nil, []byte("rewritten"), 9
	existing := entry(100, &filer_pb.FileChunk{FileId: "7,04637037d6", SourceFileId: "6,03637037d6", Size: 20, IsChunkManifest: true})

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, &sourceFilerServer{entry: after, volumeUrl: "127.0.0.1:1", resolvable: resolvableVolumeIDs})
	go server.Serve(listener)
	t.Cleanup(func() { server.Stop(); pb.InvalidateGrpcConnection(listener.Addr().String()) })
	filerSrc := &source.FilerSource{}
	if err := filerSrc.DoInitialize(strings.TrimPrefix(sourceHttp.URL, "http://"), listener.Addr().String(), "/src", true); err != nil {
		t.Fatal(err)
	}
	filerSrc.SetGrpcDialOption(grpc.WithTransportCredentials(insecure.NewCredentials()))

	dst, dstAddr := startRecordingFiler(t, existing)
	fs := &FilerSink{
		filerSource:    filerSrc,
		dir:            "/dst",
		grpcAddress:    dstAddr,
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		executor:       util.NewLimitedConcurrentExecutor(1),
	}
	fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))

	if _, err := fs.UpdateEntry("/dst/x.bin", before, "", after, true, nil); err != nil {
		t.Fatalf("the incoming entry is complete without the old manifest: %v", err)
	}
	if got, want := proxied.Load() > 0, len(resolvableVolumeIDs) > 0; got != want {
		t.Errorf("source filer received a manifest read: got %t, want %t", got, want)
	}
	updated := dst.lastUpdate.Load()
	if updated == nil || string(updated.Content) != "rewritten" || len(updated.GetChunks()) != 0 {
		t.Fatalf("the destination must hold the incoming entry alone, got %+v", updated)
	}
}

// Without the old manifest the incoming entry is copied whole only when that is
// possible and the volume is known to be missing. Otherwise the event must fail,
// so it is retried, and leave the destination as it is.
func TestUpdateEntryKeepsFailingOnUnreadableManifest(t *testing.T) {
	// A whole copy gives up on the missing manifest after the grace, and skips
	// the event because the source still serves other chunks.
	prevRetryWaitTime, prevGrace := util.RetryWaitTime, sourceRecoveryGrace
	util.RetryWaitTime = 2 * time.Second // one retry; the loop needs more than its first wait to run
	sourceRecoveryGrace = 500 * time.Millisecond
	t.Cleanup(func() { util.RetryWaitTime, sourceRecoveryGrace = prevRetryWaitTime, prevGrace })

	entry := func(mtime int64, chunks ...*filer_pb.FileChunk) *filer_pb.Entry {
		return &filer_pb.Entry{Name: "x.bin", Attributes: &filer_pb.FuseAttributes{Mtime: mtime, FileSize: 20}, Chunks: chunks}
	}
	manifest := &filer_pb.FileChunk{FileId: "6,03637037d6", Size: 20, IsChunkManifest: true}
	rewritten := entry(200)
	rewritten.Content, rewritten.Attributes.FileSize = []byte("rewritten"), 9
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "05637037d6") {
			http.NotFound(w, r)
			return
		}
		w.Write([]byte("chunk bytes"))
	}))
	defer volume.Close()

	for _, tc := range []struct {
		name       string
		after      *filer_pb.Entry
		unanswered bool
	}{
		{"both entries share the manifest of a missing volume", entry(200, manifest), false},
		{"the volume lookup got no answer", rewritten, true},
		{"no answer for the old manifest, 404 for the incoming one", entry(200, &filer_pb.FileChunk{FileId: "5,05637037d6", Size: 20, IsChunkManifest: true}), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dst, dstAddr := startRecordingFiler(t, entry(100, &filer_pb.FileChunk{FileId: "7,04637037d6", SourceFileId: "6,03637037d6", Size: 20, IsChunkManifest: true}))
			fs := &FilerSink{
				filerSource:    startSourceFilerServer(t, &sourceFilerServer{entry: tc.after, volumeUrl: strings.TrimPrefix(volume.URL, "http://"), resolvable: []string{"5"}, unanswered: tc.unanswered}),
				dir:            "/dst",
				grpcAddress:    dstAddr,
				grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
				executor:       util.NewLimitedConcurrentExecutor(1),
			}
			fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))
			fs.sourceServed("5,01637037d6")

			// the sink remembers what was missing, so a replay after the grace
			// can skip an event that failed the first time
			for attempt := 1; attempt <= 2; attempt++ {
				if _, err := fs.UpdateEntry("/dst/x.bin", entry(100, manifest), "", tc.after, true, nil); err == nil {
					t.Errorf("attempt %d: the event must fail so that it is retried", attempt)
				}
				if attempt == 1 {
					time.Sleep(sourceRecoveryGrace + 100*time.Millisecond)
				}
			}
			if updated := dst.lastUpdate.Load(); updated != nil {
				t.Errorf("the destination must be left as it is, got %+v", updated)
			}
		})
	}
}

// A target that refuses an upload with a 4xx verdict (such as the configured
// file size limit) will refuse the same bytes on every attempt. fetchAndWrite
// must return that error to a caller that logs it and moves on.
func TestFetchAndWriteStopsOnPermanentUploadRejection(t *testing.T) {
	var sourceHits atomic.Int32
	sourceVolume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sourceHits.Add(1)
		w.Write([]byte("chunk bytes"))
	}))
	defer sourceVolume.Close()

	var uploadHits atomic.Int32
	targetVolume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		uploadHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprint(w, `{"error":"file over the limited 10 bytes"}`)
	}))
	defer targetVolume.Close()

	targetAddr := strings.TrimPrefix(targetVolume.URL, "http://")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	targetServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(targetServer, &cipherTargetFiler{cipher: false, volume: targetAddr})
	go targetServer.Serve(listener)
	t.Cleanup(func() { targetServer.Stop(); pb.InvalidateGrpcConnection(listener.Addr().String()) })

	live := &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{Mtime: 5},
		Chunks:     []*filer_pb.FileChunk{{FileId: "5617,01abc", Size: uint64(len("chunk bytes"))}},
	}
	fs := &FilerSink{
		filerSource:    startSourceFilerWithEntry(t, live, strings.TrimPrefix(sourceVolume.URL, "http://"), "5617"),
		grpcAddress:    listener.Addr().String(),
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		dir:            "/dst",
		executor:       util.NewLimitedConcurrentExecutor(1),
	}
	fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))
	fs.SetDisableErrorRetry(true)

	done := make(chan error, 1)
	go func() {
		_, fetchErr := fs.fetchAndWrite(live.Chunks[0], "/dst/x.bin", live, "")
		done <- fetchErr
	}()
	select {
	case fetchErr := <-done:
		if fetchErr == nil {
			t.Fatal("expected the target rejection to propagate")
		}
		if !operation.IsUploadRejected(fetchErr) {
			t.Fatalf("expected a permanent upload rejection, got %v", fetchErr)
		}
		if !strings.Contains(fetchErr.Error(), "file over the limited") {
			t.Fatalf("error lost the target reason: %v", fetchErr)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("fetchAndWrite kept retrying a permanent target rejection")
	}
	if got := sourceHits.Load(); got != 1 {
		t.Fatalf("source chunk was fetched %d times, want 1: the rejected upload must not be retried", got)
	}
	if got := uploadHits.Load(); got == 0 {
		t.Fatal("the target upload was never attempted")
	}
}

// A target that is briefly out of upload capacity answers with backpressure
// (503 or 429). That answer says "retry later", not "this chunk can never be
// written": the sink keeps waiting for capacity and replication resumes once the
// target clears.
func TestFetchAndWriteKeepsRetryingTargetBackpressure(t *testing.T) {
	prevRetryWaitTime := util.RetryWaitTime
	util.RetryWaitTime = time.Millisecond // one upload attempt per sink attempt; the sink loop's wait paces the test
	t.Cleanup(func() { util.RetryWaitTime = prevRetryWaitTime })
	var waits []time.Duration
	prevSleep := transientBackoffSleep
	transientBackoffSleep = func(d time.Duration) { waits = append(waits, d) }
	t.Cleanup(func() { transientBackoffSleep = prevSleep })

	sourceVolume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("chunk bytes"))
	}))
	defer sourceVolume.Close()

	var uploadHits atomic.Int32
	const busyAnswers = 3
	targetVolume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if uploadHits.Add(1) <= busyAnswers {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			fmt.Fprint(w, `{"error":"reject because inflight upload data reached the limit, retry later"}`)
			return
		}
		w.WriteHeader(http.StatusCreated)
		fmt.Fprint(w, `{"size":11}`)
	}))
	defer targetVolume.Close()

	targetAddr := strings.TrimPrefix(targetVolume.URL, "http://")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	targetServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(targetServer, &cipherTargetFiler{cipher: false, volume: targetAddr})
	go targetServer.Serve(listener)
	t.Cleanup(func() { targetServer.Stop(); pb.InvalidateGrpcConnection(listener.Addr().String()) })

	live := &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{Mtime: 5},
		Chunks:     []*filer_pb.FileChunk{{FileId: "5617,01abc", Size: uint64(len("chunk bytes"))}},
	}
	fs := &FilerSink{
		filerSource:    startSourceFilerWithEntry(t, live, strings.TrimPrefix(sourceVolume.URL, "http://"), "5617"),
		grpcAddress:    listener.Addr().String(),
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		dir:            "/dst",
		executor:       util.NewLimitedConcurrentExecutor(1),
	}
	fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))

	done := make(chan error, 1)
	go func() {
		_, fetchErr := fs.fetchAndWrite(live.Chunks[0], "/dst/x.bin", live, "")
		done <- fetchErr
	}()
	select {
	case fetchErr := <-done:
		if fetchErr != nil {
			t.Fatalf("backpressure that cleared must not fail replication: %v", fetchErr)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("fetchAndWrite did not resume after target backpressure cleared")
	}
	if got := uploadHits.Load(); got <= busyAnswers {
		t.Fatalf("target was uploaded %d times, want the %d busy answers plus the successful one", got, busyAnswers)
	}
	if len(waits) != busyAnswers {
		t.Fatalf("target backpressure backed off %d times, want %d", len(waits), busyAnswers)
	}
	for i := 1; i < len(waits); i++ {
		if waits[i] <= waits[i-1] {
			t.Fatalf("backpressure wait did not grow: %v", waits)
		}
	}
}

// The transient classifier matches keywords in the whole error text, and a
// source read error carries the source URL and the server's message. A
// persistent HTTP status must be classified by its status code, so neither a
// hostname containing "unavailable" nor a 500 whose message says so counts as a
// network error. Backpressure refusals stay retryable.
func TestIsRetryableSourceError(t *testing.T) {
	wrapped := func(status int, text string) error {
		return fmt.Errorf("read part 5617,01abc: %w", &util_http.HTTPStatusError{
			StatusCode: status,
			Err:        errors.New(text),
		})
	}
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"503 refusal", wrapped(http.StatusServiceUnavailable, "http://unavailable.example:8080/5617,01abc: 503 Service Unavailable: retry later"), true},
		{"429 refusal", wrapped(http.StatusTooManyRequests, "http://127.0.0.1:8080/5617,01abc: 429 Too Many Requests"), true},
		{"502 of a proxy", wrapped(http.StatusBadGateway, "http://127.0.0.1:8080/5617,01abc: 502 Bad Gateway"), true},
		{"504 of a proxy", wrapped(http.StatusGatewayTimeout, "http://127.0.0.1:8080/5617,01abc: 504 Gateway Timeout"), true},
		{"500 with transient message", wrapped(http.StatusInternalServerError, "http://127.0.0.1:8080/5617,01abc: 500 Internal Server Error: service unavailable"), false},
		{"500 behind transient hostname", wrapped(http.StatusInternalServerError, "http://unavailable.example:8080/5617,01abc: 500 Internal Server Error"), false},
		{"404", wrapped(http.StatusNotFound, "http://unavailable.example:8080/5617,01abc: 404 Not Found"), false},
		{"redirect 301", wrapped(http.StatusMovedPermanently, "http://127.0.0.1:8080/5617,01abc: 301 Moved Permanently"), false},
		{"eof", io.EOF, true},
		{"connection reset", errors.New("read tcp: connection reset by peer"), true},
		{"unrelated", errors.New("size mismatch"), false},
		{"nil", nil, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := isRetryableSourceError(tc.err); got != tc.want {
				t.Fatalf("isRetryableSourceError(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

// A source answering 500 with a message that names a transient keyword is
// still a persistent answer: it must come back like any other non-network
// source failure instead of retrying forever through the keyword matcher.
func TestFetchAndWriteBoundsSourceStatusWithTransientMessage(t *testing.T) {
	prevGrace := sourceRecoveryGrace
	sourceRecoveryGrace = 0
	t.Cleanup(func() { sourceRecoveryGrace = prevGrace })

	var sourceHits atomic.Int32
	sourceListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { sourceListener.Close() })
	go func() {
		for {
			conn, err := sourceListener.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				br := bufio.NewReader(conn)
				for {
					line, err := br.ReadString('\n')
					if err != nil || line == "\r\n" {
						break
					}
				}
				sourceHits.Add(1)
				// A raw status line puts "unavailable" into response.Status, the
				// only transient keyword path DownloadFileWithClient keeps.
				fmt.Fprint(conn, "HTTP/1.1 500 unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
			}(conn)
		}
	}()

	live := &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{Mtime: 5},
		Chunks:     []*filer_pb.FileChunk{{FileId: "5617,01abc", Size: 10}},
	}
	fs := &FilerSink{
		filerSource: startSourceFilerWithEntry(t, live, sourceListener.Addr().String(), "5617"),
		dir:         "/dst",
		executor:    util.NewLimitedConcurrentExecutor(1),
	}
	fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))
	fs.SetDisableErrorRetry(true)

	done := make(chan error, 1)
	go func() {
		_, fetchErr := fs.fetchAndWrite(&filer_pb.FileChunk{FileId: "5617,01abc", Size: 10}, "/dst/x.bin", live, "")
		done <- fetchErr
	}()
	select {
	case fetchErr := <-done:
		if fetchErr == nil {
			t.Fatal("expected the source 500 to propagate")
		}
		if !strings.Contains(fetchErr.Error(), "500") {
			t.Fatalf("error lost the source status: %v", fetchErr)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("fetchAndWrite kept retrying a persistent source status with a transient keyword")
	}
	if got := sourceHits.Load(); got != 1 {
		t.Fatalf("source was read %d times, want 1", got)
	}
}

// A 201 response whose body is cut off is still an interrupted transport
// reply, not an answered upload failure: it must stay retryable so temporary
// connection errors are waited out.
func TestInterruptedSuccessReplyRemainsRetryableUploadError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "100")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte("{"))
	}))
	defer server.Close()

	uploader := operation.NewUploaderWithHttpClient(&http.Client{})
	_, err := uploader.UploadData(context.Background(), []byte("chunk bytes"), &operation.UploadOption{
		UploadUrl:   server.URL + "/1,01abc",
		MaxAttempts: 1,
	})
	if err == nil {
		t.Fatal("upload succeeded despite the truncated 201 response")
	}
	if !operation.IsUploadAnswered(err) {
		t.Fatalf("expected a 201 reply to count as answered, got %v", err)
	}
	if operation.IsUploadAnsweredFailure(err) {
		t.Fatalf("truncated 201 reply must not count as an answered failure, got %v", err)
	}
	if !operation.IsUploadResponseInterrupted(err) {
		t.Fatalf("truncated 201 reply should count as interrupted, got %v", err)
	}
	if !isRetryableUploadError(err) {
		t.Fatalf("truncated 201 reply should remain a retryable upload error, got %v", err)
	}
}

// An HTTP/2 stream reset after the 201 headers is the same transport
// interruption as a truncated HTTP/1 reply and must stay retryable.
func TestHTTP2StreamResetRemainsRetryableUploadError(t *testing.T) {
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte("{"))
		w.(http.Flusher).Flush()
		time.Sleep(50 * time.Millisecond)
		panic(http.ErrAbortHandler)
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()

	uploader := operation.NewUploaderWithHttpClient(server.Client())
	_, err := uploader.UploadData(context.Background(), []byte("chunk bytes"), &operation.UploadOption{
		UploadUrl:   server.URL + "/1,01abc",
		MaxAttempts: 1,
	})
	if err == nil {
		t.Fatal("upload succeeded despite the HTTP/2 stream reset")
	}
	if operation.IsUploadAnsweredFailure(err) {
		t.Fatalf("HTTP/2 stream reset must not count as an answered failure, got %v", err)
	}
	if !operation.IsUploadResponseInterrupted(err) {
		t.Fatalf("HTTP/2 stream reset should count as interrupted, got %v", err)
	}
	if !isRetryableUploadError(err) {
		t.Fatalf("HTTP/2 stream reset should remain a retryable upload error, got %v", err)
	}
}

// A deterministic decoding failure from a complete compressed reply is not a
// transport interruption and must not be waited out as one.
func TestInvalidCompressedReplyIsNotRetryable(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Encoding", "gzip")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(strings.Repeat("not-gzip", 4)))
	}))
	defer server.Close()

	uploader := operation.NewUploaderWithHttpClient(&http.Client{})
	_, err := uploader.UploadData(context.Background(), []byte("chunk bytes"), &operation.UploadOption{
		UploadUrl:   server.URL + "/1,01abc",
		MaxAttempts: 1,
	})
	if err == nil {
		t.Fatal("upload succeeded despite the invalid compressed reply")
	}
	if !operation.IsUploadAnswered(err) {
		t.Fatalf("expected a 200 reply to count as answered, got %v", err)
	}
	if operation.IsUploadResponseInterrupted(err) {
		t.Fatalf("deterministic gzip failure must not count as interrupted, got %v", err)
	}
	if isRetryableUploadError(err) {
		t.Fatalf("deterministic gzip failure must not count as a network error, got %v", err)
	}
}

// A complete reply with an invalid payload is an answered non-network failure,
// even when the target host name contains a word matching the transient matcher.
func TestMalformedReplyCannotBypassAttemptBoundByHostname(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("{not json"))
	}))
	defer server.Close()

	transport := &http.Transport{
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, strings.TrimPrefix(server.URL, "http://"))
		},
	}
	t.Cleanup(transport.CloseIdleConnections)
	uploader := operation.NewUploaderWithHttpClient(&http.Client{Transport: transport})
	_, err := uploader.UploadData(context.Background(), []byte("chunk bytes"), &operation.UploadOption{
		UploadUrl:   "http://transport-volume.example/1,01abc",
		MaxAttempts: 1,
	})
	if err == nil {
		t.Fatal("upload succeeded despite the malformed 200 reply")
	}
	if !operation.IsUploadAnswered(err) {
		t.Fatalf("expected a 200 reply to count as answered, got %v", err)
	}
	if operation.IsUploadResponseInterrupted(err) {
		t.Fatalf("complete malformed reply must not count as interrupted, got %v", err)
	}
	if isRetryableUploadError(err) {
		t.Fatalf("malformed reply must not count as a network error via its host name, got %v", err)
	}
}

// An upload failure the target answered with an HTTP status is not a network
// interruption: matching keywords in the formatted target URL would let a
// host name containing "unavailable" make both loops retry it forever. Use a
// 409 without the refused-before-append marker so the uploader returns it
// without its own long reassignment loop, keeping this regression test fast.
func TestAnsweredUploadFailureCannotBypassAttemptBoundByHostname(t *testing.T) {
	prevRetryWaitTime, prevGrace := util.RetryWaitTime, sourceRecoveryGrace
	util.RetryWaitTime, sourceRecoveryGrace = time.Millisecond, 0
	t.Cleanup(func() { util.RetryWaitTime, sourceRecoveryGrace = prevRetryWaitTime, prevGrace })

	sourceVolume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("chunk bytes"))
	}))
	defer sourceVolume.Close()

	var uploads atomic.Int32
	targetVolume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		uploads.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusConflict)
		fmt.Fprint(w, `{"error":"checksum failed"}`)
	}))
	defer targetVolume.Close()
	targetAddr := strings.TrimPrefix(targetVolume.URL, "http://")

	// The assigned host contains "unavailable", a transient keyword, while the
	// connection still reaches the local target that answers 409.
	transport := &http.Transport{
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, targetAddr)
		},
	}
	t.Cleanup(transport.CloseIdleConnections)
	uploadClient := &http.Client{Transport: transport}

	targetServer := func(t *testing.T) string {
		t.Helper()
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		server := grpc.NewServer()
		filer_pb.RegisterSeaweedFilerServer(server, &cipherTargetFiler{cipher: false, volume: "unavailable-target.example:8080"})
		go server.Serve(listener)
		t.Cleanup(func() { server.Stop(); pb.InvalidateGrpcConnection(listener.Addr().String()) })
		return listener.Addr().String()
	}

	t.Run("chunk upload", func(t *testing.T) {
		live := &filer_pb.Entry{
			Attributes: &filer_pb.FuseAttributes{Mtime: 5},
			Chunks:     []*filer_pb.FileChunk{{FileId: "5617,01abc", Size: uint64(len("chunk bytes"))}},
		}
		fs := &FilerSink{
			filerSource:    startSourceFilerWithEntry(t, live, strings.TrimPrefix(sourceVolume.URL, "http://"), "5617"),
			grpcAddress:    targetServer(t),
			grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
			dir:            "/dst",
			executor:       util.NewLimitedConcurrentExecutor(1),
		}
		fs.SetUploader(operation.NewUploaderWithHttpClient(uploadClient))
		fs.SetDisableErrorRetry(true)

		done := make(chan error, 1)
		go func() {
			_, fetchErr := fs.fetchAndWrite(live.Chunks[0], "/dst/x.bin", live, "")
			done <- fetchErr
		}()
		select {
		case fetchErr := <-done:
			require.ErrorContains(t, fetchErr, "checksum failed")
			require.NotZero(t, uploads.Swap(0), "the target answered the upload")
		case <-time.After(10 * time.Second):
			t.Fatal("fetchAndWrite kept retrying an answered upload failure because the target host contains a transient keyword")
		}
	})

	t.Run("manifest upload", func(t *testing.T) {
		live := &filer_pb.Entry{
			Name:       "x.bin",
			Attributes: &filer_pb.FuseAttributes{Mtime: 5},
			Chunks:     []*filer_pb.FileChunk{{FileId: "7,01abc", Size: 11}},
		}
		fs := &FilerSink{
			filerSource:    startSourceFilerWithEntry(t, live, "", "7"),
			grpcAddress:    targetServer(t),
			grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
			dir:            "/dst",
			executor:       util.NewLimitedConcurrentExecutor(1),
		}
		fs.SetUploader(operation.NewUploaderWithHttpClient(uploadClient))
		fs.SetDisableErrorRetry(true)

		done := make(chan error, 1)
		go func() {
			_, uploadErr := fs.uploadManifestChunk("/dst/x.bin", live, "7,01abc", make([]byte, 11), false)
			done <- uploadErr
		}()
		select {
		case uploadErr := <-done:
			require.ErrorContains(t, uploadErr, "checksum failed")
			require.NotZero(t, uploads.Swap(0), "the target answered the upload")
		case <-time.After(10 * time.Second):
			t.Fatal("uploadManifestChunk kept retrying an answered upload failure because the target host contains a transient keyword")
		}
	})
}

// A busy target (503 backpressure) does not end the manifest upload either: the
// manifest is uploaded once capacity returns.
func TestUploadManifestChunkKeepsRetryingTargetBackpressure(t *testing.T) {
	prevRetryWaitTime := util.RetryWaitTime
	util.RetryWaitTime = time.Millisecond
	t.Cleanup(func() { util.RetryWaitTime = prevRetryWaitTime })

	var uploadHits atomic.Int32
	const busyAnswers = 3
	targetVolume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if uploadHits.Add(1) <= busyAnswers {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			fmt.Fprint(w, `{"error":"refused: container memory is near its limit, retry later"}`)
			return
		}
		w.WriteHeader(http.StatusCreated)
		fmt.Fprint(w, `{"size":11}`)
	}))
	defer targetVolume.Close()

	targetAddr := strings.TrimPrefix(targetVolume.URL, "http://")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	targetServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(targetServer, &cipherTargetFiler{cipher: false, volume: targetAddr})
	go targetServer.Serve(listener)
	t.Cleanup(func() { targetServer.Stop(); pb.InvalidateGrpcConnection(listener.Addr().String()) })

	live := &filer_pb.Entry{
		Name:       "x.bin",
		Attributes: &filer_pb.FuseAttributes{Mtime: 5},
		Chunks:     []*filer_pb.FileChunk{{FileId: "7,01abc", Size: 11, IsChunkManifest: true}},
	}
	fs := &FilerSink{
		filerSource:    startSourceFilerWithEntry(t, live, "", "7"),
		grpcAddress:    listener.Addr().String(),
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		dir:            "/dst",
		executor:       util.NewLimitedConcurrentExecutor(1),
	}
	fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))

	done := make(chan error, 1)
	go func() {
		_, uploadErr := fs.uploadManifestChunk("/dst/x.bin", live, "7,01abc", make([]byte, 11), false)
		done <- uploadErr
	}()
	select {
	case uploadErr := <-done:
		if uploadErr != nil {
			t.Fatalf("backpressure that cleared must not fail the manifest upload: %v", uploadErr)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("uploadManifestChunk did not resume after target backpressure cleared")
	}
	if got := uploadHits.Load(); got <= busyAnswers {
		t.Fatalf("target was uploaded %d times, want the %d busy answers plus the successful one", got, busyAnswers)
	}
}

// A filer removes only the name of a file whose ttl is over, so the data needs a
// ttl of its own, and a name must not outlive its data.
func TestNameAndDataExpireTogether(t *testing.T) {
	const age = 1000
	for name, tc := range map[string]struct {
		sinkTtl, fileTtl int32
		s3Expiry         bool
		data, file       int32
	}{
		"no ttl":                      {0, 0, false, 0, 0},
		"ttl of the file":             {0, 5000, false, 5000, 5000},
		"ttl of the sink":             {600, 0, false, 600, 600 + age},
		"the file's is sooner":        {6000, 5000, false, 5000, 5000},
		"the sink's is sooner":        {600, 5000, false, 600, 600 + age},
		"S3 removes the data as well": {0, 5000, true, 0, 5000},
	} {
		t.Run(name, func(t *testing.T) {
			file := sourceFile("f", 100, 100, "ab")
			file.Attributes.Crtime, file.Attributes.TtlSec = time.Now().Unix()-age, tc.fileTtl
			if tc.s3Expiry {
				file.Extended = map[string][]byte{s3_constants.SeaweedFSExpiresS3: []byte("true")}
			}
			target, fs := newMoveCluster(t, liveAt(file))
			fs.ttlSec = tc.sinkTtl
			require.NoError(t, fs.CreateEntry("/dst/f", file, nil))
			require.Equal(t, tc.data, target.dataTtlSec)
			require.InDelta(t, tc.file, target.at("/dst/f").Attributes.TtlSec, 5)

			changed := proto.Clone(file).(*filer_pb.Entry)
			changed.Attributes.FileMode = 0o600
			_, err := fs.UpdateEntry("/dst/f", file, "/dst", changed, true, nil)
			require.NoError(t, err)
			require.InDelta(t, tc.file, target.at("/dst/f").Attributes.TtlSec, 5, "after a chmod")
		})
	}
	t.Run("written again", func(t *testing.T) {
		const age = 1000
		file := sourceFile("f", 100, 100, "ab")
		file.Attributes.Crtime = time.Now().Unix() - age
		source := file
		target, fs := newMoveCluster(t, func(dir, name string) (*filer_pb.Entry, error) { return liveAt(source)(dir, name) })
		fs.ttlSec = 600
		require.NoError(t, fs.CreateEntry("/dst/f", file, nil))
		copied := target.at("/dst/f")
		copied.Attributes.TtlSec = 700 // as it was some time ago
		target.put("/dst", copied)
		changed := sourceFile("f", 200, 200, "cx")
		changed.Attributes.Crtime = file.Attributes.Crtime
		source = changed
		_, err := fs.UpdateEntry("/dst/f", file, "/dst", changed, true, nil)
		require.NoError(t, err)
		require.InDelta(t, 600+age, target.at("/dst/f").Attributes.TtlSec, 5, "the new data stays for the whole ttl")
	})
	t.Run("over an older file", func(t *testing.T) {
		// the filer keeps the creation time of the file that is there
		const age = 3000
		made := time.Now().Unix()
		onTarget := sourceFile("f", 50, 50, "b")
		onTarget.Attributes.Crtime = made - age
		file, changed := sourceFile("f", 100, 100, "ab"), sourceFile("f", 200, 200, "cx")
		file.Attributes.Crtime, changed.Attributes.Crtime = made-10, made-10
		for name, tc := range map[string]struct {
			live  *filer_pb.Entry
			write func(fs *FilerSink) error
		}{
			"create": {file, func(fs *FilerSink) error { return fs.CreateEntry("/dst/f", file, nil) }},
			"update": {changed, func(fs *FilerSink) error {
				_, err := fs.UpdateEntry("/dst/f", file, "/dst", changed, true, nil)
				return err
			}},
		} {
			t.Run(name, func(t *testing.T) {
				target, fs := newMoveCluster(t, liveAt(tc.live))
				fs.ttlSec = 600
				target.put("/dst", onTarget)
				require.NoError(t, tc.write(fs))
				require.Len(t, target.at("/dst/f").Chunks, 2)
				require.InDelta(t, 600+age, target.at("/dst/f").Attributes.TtlSec, 5)
			})
		}
	})
	t.Run("S3 object", func(t *testing.T) {
		// the filer counts from the last change once an object has a ttl
		now := time.Now().Unix()
		file := sourceFile("f", now-100, now-100, "ab")
		file.Attributes.Crtime, file.Extended = now-3000, map[string][]byte{s3_constants.ExtETagKey: []byte("e")}
		target, fs := newMoveCluster(t, liveAt(file))
		fs.ttlSec = 600
		require.NoError(t, fs.CreateEntry("/dst/f", file, nil))
		require.InDelta(t, 700, target.at("/dst/f").Attributes.TtlSec, 5)

		tagged := proto.Clone(file).(*filer_pb.Entry)
		tagged.Attributes.Mtime, tagged.Attributes.Ctime = now-40, now-40
		_, err := fs.UpdateEntry("/dst/f", file, "/dst", tagged, true, nil)
		require.NoError(t, err)
		require.InDelta(t, 640, target.at("/dst/f").Attributes.TtlSec, 5)
		require.Contains(t, target.at("/dst/f").Extended, s3_constants.SeaweedFSExpiresS3)
		require.NotContains(t, tagged.Extended, s3_constants.SeaweedFSExpiresS3)
	})
	t.Run("S3 object comes again", func(t *testing.T) {
		now := time.Now().Unix()
		file := sourceFile("f", now-100, now-100, "ab")
		file.Attributes.Crtime, file.Extended = now-3000, map[string][]byte{s3_constants.ExtETagKey: []byte("e")}
		source := file
		target, fs := newMoveCluster(t, func(dir, name string) (*filer_pb.Entry, error) { return liveAt(source)(dir, name) })
		fs.ttlSec = 600
		require.NoError(t, fs.CreateEntry("/dst/f", file, nil))
		for _, mtime := range []int64{now - 100, now - 40} {
			source = proto.Clone(file).(*filer_pb.Entry)
			source.Attributes.Mtime, source.Attributes.Ctime = mtime, mtime
			source.Extended["X-Amz-Tagging-a"] = []byte("b")
			require.NoError(t, fs.CreateEntry("/dst/f", source, nil))
			got := target.at("/dst/f")
			require.Contains(t, got.Extended, "X-Amz-Tagging-a")
			require.Contains(t, got.Extended, s3_constants.SeaweedFSExpiresS3)
			require.InDelta(t, now+600, got.Attributes.Mtime+int64(got.Attributes.TtlSec), 5)
		}
	})
	t.Run("S3 object gets a longer ttl on the source", func(t *testing.T) {
		now := time.Now().Unix()
		file := sourceFile("f", now-500, now-500, "ab")
		file.Attributes.Crtime, file.Attributes.TtlSec = now-3000, 600
		file.Extended = map[string][]byte{s3_constants.ExtETagKey: []byte("e"), s3_constants.SeaweedFSExpiresS3: []byte("true")}
		longer := proto.Clone(file).(*filer_pb.Entry)
		longer.Attributes.Mtime, longer.Attributes.Ctime, longer.Attributes.TtlSec = now, now, 900
		target, fs := newMoveCluster(t, liveAt(longer))
		target.put("/dst", copyOf(file))
		require.NoError(t, fs.CreateEntry("/dst/f", longer, nil))
		require.Equal(t, now, target.at("/dst/f").Attributes.Mtime)
		require.Equal(t, int32(900), target.at("/dst/f").Attributes.TtlSec)
	})
	t.Run("the ttl is taken away", func(t *testing.T) {
		file := sourceFile("f", 100, 100, "ab")
		file.Attributes.Crtime, file.Attributes.TtlSec = time.Now().Unix(), 5000
		target, fs := newMoveCluster(t, liveAt(file))
		require.NoError(t, fs.CreateEntry("/dst/f", file, nil))
		require.Equal(t, int32(5000), target.dataTtlSec)
		before := target.at("/dst/f").Chunks[0].GetFileIdString()

		kept := proto.Clone(file).(*filer_pb.Entry)
		kept.Attributes.TtlSec = 0
		_, err := fs.UpdateEntry("/dst/f", file, "/dst", kept, true, nil)
		require.NoError(t, err)
		require.Zero(t, target.at("/dst/f").Attributes.TtlSec)
		require.Zero(t, target.dataTtlSec, "the data still goes")
		require.NotEqual(t, before, target.at("/dst/f").Chunks[0].GetFileIdString())
	})
	t.Run("S3 ttl taken away and given again", func(t *testing.T) {
		now := time.Now().Unix()
		file := sourceFile("f", now-100, now-100, "ab")
		file.Attributes.TtlSec = 600
		file.Extended = map[string][]byte{s3_constants.ExtETagKey: []byte("e"), s3_constants.SeaweedFSExpiresS3: []byte("true")}
		source := file
		target, fs := newMoveCluster(t, func(dir, name string) (*filer_pb.Entry, error) { return liveAt(source)(dir, name) })
		target.put("/dst", copyOf(file))
		for i, ttlSec := range []int32{0, 900} {
			source = proto.Clone(file).(*filer_pb.Entry)
			source.Attributes.Mtime += int64(i) + 1
			source.Attributes.TtlSec = ttlSec
			require.NoError(t, fs.CreateEntry("/dst/f", source, nil))
			require.Equal(t, ttlSec, target.at("/dst/f").Attributes.TtlSec)
		}
	})
	t.Run("a version that is there is not copied again", func(t *testing.T) {
		now := time.Now().Unix()
		for name, prepare := range map[string]func(*filer_pb.Entry){
			"S3 object":          func(e *filer_pb.Entry) { e.Extended = map[string][]byte{s3_constants.ExtETagKey: []byte("e")} },
			"file with a ttl":    func(e *filer_pb.Entry) { e.Attributes.TtlSec = 5000 },
			"file without a ttl": func(*filer_pb.Entry) {},
		} {
			version := func(mtime int64, ids string) *filer_pb.Entry {
				e := sourceFile("f", mtime, mtime, ids)
				e.Attributes.Crtime = now - 100
				prepare(e)
				return e
			}
			t.Run(name+", latest version", func(t *testing.T) {
				file := version(now-100, "ab")
				target, fs := newMoveCluster(t, liveAt(file))
				fs.ttlSec = 600
				for range 2 {
					require.NoError(t, fs.CreateEntryLatest("/dst/f", file, nil))
				}
				require.Equal(t, 2, target.copied)
			})
			t.Run(name+", mtime set back at the end", func(t *testing.T) {
				written := []*filer_pb.Entry{version(now-90, "a"), version(now-80, "ab"), version(now-70, "abc")}
				live := version(now-100, "abcx")
				target, fs := newMoveCluster(t, liveAt(live))
				fs.ttlSec = 600
				target.put("/dst", copyOf(written[0]))
				for range 2 { // the first replaces what is there
					_, err := fs.UpdateEntry("/dst/f", written[1], "/dst", written[2], true, nil)
					require.NoError(t, err)
				}
				require.Len(t, target.sourcesAt("/dst/f"), 4)
				require.Equal(t, 4, target.copied)
			})
		}
	})
	t.Run("a copy that takes long", func(t *testing.T) {
		file := sourceFile("f", 100, 100, "ab")
		file.Attributes.Crtime = time.Now().Unix()
		target, fs := newMoveCluster(t, liveAt(file))
		fs.ttlSec = 600
		var firstCopied int64
		target.onCopy = func() {
			firstCopied = time.Now().Unix()
			time.Sleep(1100 * time.Millisecond)
		}
		require.NoError(t, fs.CreateEntry("/dst/f", file, nil))
		got := target.at("/dst/f").Attributes
		require.LessOrEqual(t, got.Crtime+int64(got.TtlSec), firstCopied+600, "the first chunk goes before the name")
	})
	t.Run("a copy from before the sink had a ttl", func(t *testing.T) {
		file := sourceFile("f", 100, 100, "ab")
		target, fs := newMoveCluster(t, liveAt(file))
		target.put("/dst", copyOf(file))
		fs.ttlSec = 600
		changed := proto.Clone(file).(*filer_pb.Entry)
		changed.Attributes.FileMode = 0o600
		_, err := fs.UpdateEntry("/dst/f", file, "/dst", changed, true, nil)
		require.NoError(t, err)
		require.Zero(t, target.at("/dst/f").Attributes.TtlSec)
	})
}
