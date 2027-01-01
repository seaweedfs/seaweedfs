package s3api

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestMapChunkedUploadErrorToS3Error(t *testing.T) {
	uploadDeadline := &url.Error{Op: "Post", URL: "http://volume:8080/3,01637037d6", Err: context.DeadlineExceeded}
	tests := []struct {
		name string
		err  error
		want s3err.ErrorCode
	}{
		{
			// A truncated body (client abort or reverse-proxy timeout) reaches
			// putToFiler tagged exactly like UploadReaderInChunks reports it.
			name: "truncated source read maps to IncompleteBody",
			err:  fmt.Errorf("%w: read chunk at offset %d (got %d bytes): %w", operation.ErrTruncatedBody, 0, 8056500, io.ErrUnexpectedEOF),
			want: s3err.ErrIncompleteBody,
		},
		{
			// A volume-server upload dropping mid-write is a server fault, not a
			// client truncation, even though it also carries io.ErrUnexpectedEOF.
			name: "volume upload unexpected EOF maps to InternalError",
			err:  fmt.Errorf("upload chunk: %w", io.ErrUnexpectedEOF),
			want: s3err.ErrInternalError,
		},
		{
			name: "payload checksum mismatch maps to BadDigest",
			err:  errors.New(s3err.ErrMsgPayloadChecksumMismatch),
			want: s3err.ErrBadDigest,
		},
		{
			name: "malformed aws-chunked body maps to IncompleteBody",
			err:  fmt.Errorf("read chunk at offset %d (got %d bytes): %w", 0, 0, errLineTooLong),
			want: s3err.ErrIncompleteBody,
		},
		{
			name: "trailer with another checksum than announced maps to InvalidRequest",
			err:  fmt.Errorf("read chunk at offset %d (got %d bytes): %w", 0, 0, errors.New(s3err.ErrMsgChecksumAlgorithmMismatch)),
			want: s3err.ErrInvalidRequest,
		},
		{
			// A signed aws-chunked stream with a missing or wrong chunk or
			// trailer signature, as UploadReaderInChunks wraps it.
			name: "chunk signature mismatch maps to SignatureDoesNotMatch",
			err:  fmt.Errorf("read chunk at offset %d (got %d bytes): %w", 0, 0, errors.New(s3err.ErrMsgChunkSignatureMismatch)),
			want: s3err.ErrSignatureDoesNotMatch,
		},
		{
			name: "oversized trailer maps to InvalidRequest",
			err:  fmt.Errorf("read chunk at offset %d (got %d bytes): %w", 0, 0, errTrailerTooLong),
			want: s3err.ErrInvalidRequest,
		},
		{
			name: "no free volumes maps to InsufficientStorage",
			err:  errors.New("assign volume: no free volumes"),
			want: s3err.ErrStorageFull,
		},
		{
			name: "master out of free volumes maps to InsufficientStorage",
			err:  fmt.Errorf("assign volume: %w", assignVolumeError(filer_pb.AssignVolumeResponseError(&filer_pb.AssignVolumeResponse{Error: "assign volume: rpc error: code = Unknown desc = No writable volumes and no free volumes left for {}"}))),
			want: s3err.ErrStorageFull,
		},
		{
			// An upload flood fills volumes faster than the master grows new
			// ones: the filer retries the assign until its deadline passes.
			name: "assign deadline with no writable volume maps to SlowDown",
			err:  fmt.Errorf("assign volume: %w", assignVolumeError(status.Error(codes.DeadlineExceeded, "context deadline exceeded"))),
			want: s3err.ErrTooManyRequest,
		},
		{
			name: "master out of writable volumes maps to SlowDown",
			err:  fmt.Errorf("assign volume: %w", assignVolumeError(status.Error(codes.ResourceExhausted, "no writable volumes for {}, volume growth in progress"))),
			want: s3err.ErrTooManyRequest,
		},
		{
			name: "assign cut by its local deadline maps to SlowDown",
			err:  fmt.Errorf("assign volume: %w", assignVolumeError(context.DeadlineExceeded)),
			want: s3err.ErrTooManyRequest,
		},
		{
			// the filer's own verdict arrives as text in its response
			name: "filer-reported assign deadline maps to SlowDown",
			err:  fmt.Errorf("assign volume: %w", assignVolumeError(filer_pb.AssignVolumeResponseError(&filer_pb.AssignVolumeResponse{Error: "assign volume: context deadline exceeded"}))),
			want: s3err.ErrTooManyRequest,
		},
		{
			name: "filer-reported no free volumes maps to InsufficientStorage",
			err:  fmt.Errorf("assign volume: %w", assignVolumeError(filer_pb.AssignVolumeResponseError(&filer_pb.AssignVolumeResponse{Error: "assign volume: no free volumes"}))),
			want: s3err.ErrStorageFull,
		},
		{
			// A deadline elsewhere in the upload is not a capacity verdict.
			name: "deadline outside the assign stays InternalError",
			err:  fmt.Errorf("upload chunk: %w", status.Error(codes.DeadlineExceeded, "context deadline exceeded")),
			want: s3err.ErrInternalError,
		},
		{
			// A write cut by its deadline is reassigned; the reassign failing
			// for another reason does not make the upload's deadline its own.
			name: "upload deadline then a reassign refused for no free volumes maps to InsufficientStorage",
			err:  fmt.Errorf("upload chunk: %w", fmt.Errorf("reassign volume after %w: %w", uploadDeadline, assignVolumeError(filer_pb.AssignVolumeResponseError(&filer_pb.AssignVolumeResponse{Error: "assign volume: no free volumes"})))),
			want: s3err.ErrStorageFull,
		},
		{
			name: "upload deadline then a reassign out of capacity maps to SlowDown",
			err:  fmt.Errorf("upload chunk: %w", fmt.Errorf("reassign volume after %w: %w", uploadDeadline, assignVolumeError(status.Error(codes.ResourceExhausted, "no writable volumes for {}, volume growth in progress")))),
			want: s3err.ErrTooManyRequest,
		},
		{
			// Over-quota (read-only) buckets must be 403, not retryable 500.
			name: "filer read-only verdict maps to AccessDenied",
			err: fmt.Errorf("upload chunk: assign volume: %w", filer_pb.AssignVolumeResponseError(&filer_pb.AssignVolumeResponse{
				Error:     "assign volume: read only: /buckets/q (e.g. bucket over quota)",
				ErrorCode: filer_pb.FilerError_READ_ONLY,
			})),
			want: s3err.ErrAccessDenied,
		},
		{
			// A full volume rejecting a write is a transient server fault the
			// client should retry, even though its text also says "read only".
			name: "volume server read-only write stays InternalError",
			err:  errors.New("upload chunk: upload data: unexpected status 500: volume 5 is read only"),
			want: s3err.ErrInternalError,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := mapChunkedUploadErrorToS3Error(context.Background(), tt.err); got != tt.want {
				t.Errorf("mapChunkedUploadErrorToS3Error(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}

// assignAnswerFiler answers every AssignVolume with the same response or error.
type assignAnswerFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	resp *filer_pb.AssignVolumeResponse
	err  error
}

func (f *assignAnswerFiler) AssignVolume(context.Context, *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
	return f.resp, f.err
}

// LookupDirectoryEntry finds nothing, so the bucket has no config to apply.
func (f *assignAnswerFiler) LookupDirectoryEntry(context.Context, *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	return &filer_pb.LookupDirectoryEntryResponse{}, nil
}

// An assign is marked out of capacity where it fails, by what the filer
// answered for it, for both PutObject's and CopyObject's assigns.
func TestAssignFailureMarkedOutOfCapacityAtItsSource(t *testing.T) {
	for _, tc := range []struct {
		name  string
		filer *assignAnswerFiler
		want  bool
	}{
		{"filer reports the assign deadline", &assignAnswerFiler{resp: &filer_pb.AssignVolumeResponse{Error: "assign volume: context deadline exceeded"}}, true},
		{"filer relays the master out of writable volumes", &assignAnswerFiler{resp: &filer_pb.AssignVolumeResponse{Error: "assign volume: rpc error: code = ResourceExhausted desc = no writable volumes for {}, volume growth in progress"}}, true},
		{"assign refused for exhausted resources", &assignAnswerFiler{err: status.Error(codes.ResourceExhausted, "no writable volumes")}, true},
		{"filer reports no free volumes", &assignAnswerFiler{resp: &filer_pb.AssignVolumeResponse{Error: "assign volume: no free volumes"}}, false},
		{"assign fails inside the filer", &assignAnswerFiler{err: status.Error(codes.Internal, "filer store unavailable")}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s3a := newPutTestServer(t, startFakeFiler(t, tc.filer))
			_, putErr := s3a.assignUploadVolume(context.Background(), &filer_pb.AssignVolumeRequest{Count: 1})
			_, copyErr := s3a.assignNewVolume("/buckets/b/o", 1)
			for path, err := range map[string]error{"put": putErr, "copy": copyErr} {
				if err == nil {
					t.Fatalf("%s assign succeeded, want it to fail", path)
				}
				if got := isAssignOutOfCapacity(err); got != tc.want {
					t.Errorf("%s assign error %v out of capacity = %v, want %v", path, err, got, tc.want)
				}
			}
		})
	}
}

// A chunk whose write hits a deadline is reassigned. When that reassign fails,
// the upload's error names both failures; only the assign's own verdict
// decides whether the client is told to slow down.
func TestReassignAfterUploadDeadlineJudgedByTheAssign(t *testing.T) {
	for _, tc := range []struct {
		name   string
		answer string
		want   s3err.ErrorCode
	}{
		{"reassign refused for no free volumes", "assign volume: no free volumes", s3err.ErrStorageFull},
		{"filer reports the reassign deadline", "assign volume: context deadline exceeded", s3err.ErrTooManyRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s3a := newPutTestServer(t, startFakeFiler(t, &assignAnswerFiler{resp: &filer_pb.AssignVolumeResponse{Error: tc.answer}}))
			assigns := 0
			assignFunc := func(ctx context.Context, count int, expectedDataSize uint64) (*operation.VolumeAssignRequest, *operation.AssignResult, error) {
				assigns++
				if assigns == 1 {
					return nil, &operation.AssignResult{Fid: "3,01637037d6", Url: "127.0.0.1:1", PublicUrl: "127.0.0.1:1", Count: 1}, nil
				}
				_, err := s3a.assignUploadVolume(ctx, &filer_pb.AssignVolumeRequest{Count: 1})
				return nil, nil, err
			}
			uploadFunc := func(ctx context.Context, data []byte, option *operation.UploadOption) (*operation.UploadResult, error) {
				return nil, fmt.Errorf("upload data to %s: transport: %w", option.UploadUrl, context.DeadlineExceeded)
			}
			_, err := operation.UploadReaderInChunks(context.Background(), bytes.NewReader(make([]byte, 1024)), &operation.ChunkedUploadOption{
				ChunkSize:      8 * 1024,
				SmallFileLimit: 256,
				AssignFunc:     assignFunc,
				UploadFunc:     uploadFunc,
			})
			if err == nil {
				t.Fatal("upload succeeded, want it to fail")
			}
			if assigns != 2 {
				t.Fatalf("assigns = %d, want the chunk reassigned once", assigns)
			}
			if got := mapChunkedUploadErrorToS3Error(context.Background(), err); got != tc.want {
				t.Errorf("mapChunkedUploadErrorToS3Error(%v) = %v, want %v", err, got, tc.want)
			}
		})
	}
}

// A body that ends early because the peer vanished and one that ends early while the
// peer is still connected arrive as the same read error. Only the request context
// tells them apart, and they point at opposite causes, so they must not share a code.
func TestMapChunkedUploadErrorToS3ErrorClientDisconnect(t *testing.T) {
	truncated := fmt.Errorf("%w: read chunk at offset %d (got %d bytes): %w", operation.ErrTruncatedBody, 0, 0, io.ErrUnexpectedEOF)

	canceled, cancel := context.WithCancel(context.Background())
	cancel()

	deadline, cancelDeadline := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancelDeadline()

	tests := []struct {
		name string
		ctx  context.Context
		err  error
		want s3err.ErrorCode
	}{
		{
			name: "peer gone maps to ClientDisconnected",
			ctx:  canceled,
			err:  truncated,
			want: s3err.ErrClientDisconnected,
		},
		{
			name: "peer still connected stays IncompleteBody",
			ctx:  context.Background(),
			err:  truncated,
			want: s3err.ErrIncompleteBody,
		},
		{
			// A deadline is the server giving up, not the peer leaving, so it must
			// not be laundered into a client-side code.
			name: "expired deadline stays IncompleteBody",
			ctx:  deadline,
			err:  truncated,
			want: s3err.ErrIncompleteBody,
		},
		{
			// The chunk uploads run on the request context, so any error under
			// a canceled one (gRPC Canceled, transport "context canceled") is the
			// client going away, not a server fault.
			name: "upload error under a canceled context is ClientDisconnected",
			ctx:  canceled,
			err:  errors.New("assign volume: no free volumes"),
			want: s3err.ErrClientDisconnected,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := mapChunkedUploadErrorToS3Error(tt.ctx, tt.err); got != tt.want {
				t.Errorf("mapChunkedUploadErrorToS3Error() = %v, want %v", got, tt.want)
			}
		})
	}
}

// 499 must stay distinguishable from the 400 it was split out of.
func TestClientDisconnectedAPIError(t *testing.T) {
	got := s3err.GetAPIError(s3err.ErrClientDisconnected)
	if got.HTTPStatusCode != 499 {
		t.Errorf("ClientDisconnected status = %d, want 499", got.HTTPStatusCode)
	}
	if got.Code != "ClientDisconnected" {
		t.Errorf("ClientDisconnected code = %q, want %q", got.Code, "ClientDisconnected")
	}
	if s3err.GetAPIError(s3err.ErrIncompleteBody).HTTPStatusCode != 400 {
		t.Error("IncompleteBody must remain a 400")
	}
}

// readOnlyFiler refuses every write as a filer does under a read-only rule.
type readOnlyFiler struct{ *memCompleteFiler }

func (readOnlyFiler) CreateEntry(context.Context, *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	return &filer_pb.CreateEntryResponse{Error: "read only: /buckets/b/", ErrorCode: filer_pb.FilerError_READ_ONLY}, nil
}

func (readOnlyFiler) ObjectTransaction(context.Context, *filer_pb.ObjectTransactionRequest) (*filer_pb.ObjectTransactionResponse, error) {
	first := int32(0)
	return &filer_pb.ObjectTransactionResponse{Error: "mutation 0: read only: /buckets/b/", ErrorCode: filer_pb.FilerError_READ_ONLY, FailedMutation: &first}, nil
}

// A write that assigns no chunk learns that the bucket is over quota only from
// the filer refusing its entry, and answers 403 like other writes.
func TestRefusedEntryInReadOnlyBucketIsAccessDenied(t *testing.T) {
	writes := map[string]func(*S3ApiServer) s3err.ErrorCode{
		"empty PutObject": func(s3a *S3ApiServer) s3err.ErrorCode {
			r := httptest.NewRequest(http.MethodPut, "/b/o", nil)
			if state, _ := s3a.getVersioningState("b"); state == s3_constants.VersioningEnabled {
				_, _, code, _ := s3a.putVersionedObject(r, "b", "o", strings.NewReader(""), "")
				return code
			}
			_, code, _ := s3a.putToFiler(r, s3a.bucketDir("b")+"/o", strings.NewReader(""), "b", "o", 1, 0, nil, false, "")
			return code
		},
		"CreateMultipartUpload": func(s3a *S3ApiServer) s3err.ErrorCode {
			r := httptest.NewRequest(http.MethodPost, "/b/a.bin?uploads", nil)
			_, code := s3a.createMultipartUpload(r, &s3.CreateMultipartUploadInput{Bucket: aws.String("b"), Key: aws.String("a.bin")})
			return code
		},
		"CompleteMultipartUpload": func(s3a *S3ApiServer) s3err.ErrorCode {
			_, code := completeU1(s3a)
			return code
		},
	}
	for name, write := range writes {
		for _, versioning := range []string{"", s3_constants.VersioningEnabled, s3_constants.VersioningSuspended} {
			for _, routed := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s versioning=%q routed=%v", name, versioning, routed), func(t *testing.T) {
					f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
					seeded := newCompleteTestServer(t, f)
					seeded.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: versioning})
					s3a := newFailoverTestServer(t, startFakeFiler(t, readOnlyFiler{f}))
					s3a.bucketConfigCache = seeded.bucketConfigCache
					if routed {
						routeToOwner(s3a)
					}
					if code := write(s3a); code != s3err.ErrAccessDenied {
						t.Errorf("code = %v, want AccessDenied", s3err.GetAPIError(code).Code)
					}
				})
			}
		}
	}
}
