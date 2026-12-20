package s3api

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestMapChunkedUploadErrorToS3Error(t *testing.T) {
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
			name: "payload checksum mismatch maps to InvalidDigest",
			err:  errors.New(s3err.ErrMsgPayloadChecksumMismatch),
			want: s3err.ErrInvalidDigest,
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
			name: "other errors map to InternalError",
			err:  errors.New("assign volume: no free volumes"),
			want: s3err.ErrInternalError,
		},
		{
			// An upload flood fills volumes faster than the master grows new
			// ones: the filer retries the assign until its deadline passes.
			name: "assign deadline with no writable volume maps to SlowDown",
			err:  fmt.Errorf("assign volume: %w", fmt.Errorf("assign volume: %w", status.Error(codes.DeadlineExceeded, "context deadline exceeded"))),
			want: s3err.ErrTooManyRequest,
		},
		{
			name: "master out of writable volumes maps to SlowDown",
			err:  fmt.Errorf("assign volume: %w", status.Error(codes.ResourceExhausted, "no writable volumes for {}, volume growth in progress")),
			want: s3err.ErrTooManyRequest,
		},
		{
			name: "assign cut by its local deadline maps to SlowDown",
			err:  fmt.Errorf("assign volume: %w", context.DeadlineExceeded),
			want: s3err.ErrTooManyRequest,
		},
		{
			// A deadline elsewhere in the upload is not a capacity verdict.
			name: "deadline outside the assign stays InternalError",
			err:  fmt.Errorf("upload chunk: %w", status.Error(codes.DeadlineExceeded, "context deadline exceeded")),
			want: s3err.ErrInternalError,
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
