package operation

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// A chunk's assigns and writes share ChunkTimeout. Here the first assign is
// slow, the volume refuses the write for lack of budget, and the second assign
// is as slow again: without the bound the chunk waits for both assigns, with it
// the chunk ends at its deadline and says so.
func TestChunkTimeoutBoundsAChunksAssignsAndWrites(t *testing.T) {
	// A 4 KiB chunk's write then needs a few milliseconds at the minimum body
	// rate, well inside every bound below.
	setUploadBodyMinWait(t, 0)
	const assignTakes = 200 * time.Millisecond
	for _, tc := range []struct {
		name         string
		chunkTimeout time.Duration
		callerWait   time.Duration // 0: the caller sets no deadline of its own
		wantTimedOut bool
		wantAssigns  int32
	}{
		{"bounded", 300 * time.Millisecond, 0, true, 2},
		{"unbounded", 0, 0, false, 2},
		{"caller's deadline first", 5 * time.Second, 100 * time.Millisecond, false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			if tc.callerWait > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, tc.callerWait)
				defer cancel()
			}
			var assigns, deadlines atomic.Int32
			assign := func(ctx context.Context, count int, expectedDataSize uint64) (*VolumeAssignRequest, *AssignResult, error) {
				n := assigns.Add(1)
				if _, ok := ctx.Deadline(); ok {
					deadlines.Add(1)
				}
				select {
				case <-time.After(assignTakes):
				case <-ctx.Done():
					return nil, nil, fmt.Errorf("assign volume: %w", ctx.Err())
				}
				return nil, &AssignResult{Fid: fmt.Sprintf("%d,0a0b0c0d", n), Url: "127.0.0.1:1", Count: 1}, nil
			}
			refuse := func(ctx context.Context, data []byte, option *UploadOption) (*UploadResult, error) {
				return nil, &uploadStatusError{StatusCode: http.StatusServiceUnavailable, err: errors.New("reject because inflight upload data exceeds the limit")}
			}

			start := time.Now()
			_, err := UploadReaderInChunks(ctx, bytes.NewReader(make([]byte, 4096)), &ChunkedUploadOption{
				ChunkSize:    8 * 1024,
				ChunkTimeout: tc.chunkTimeout,
				AssignFunc:   assign,
				UploadFunc:   refuse,
			})
			elapsed := time.Since(start)

			if err == nil {
				t.Fatal("upload succeeded against a volume that refuses every write")
			}
			if got := errors.Is(err, ErrChunkTimedOut); got != tc.wantTimedOut {
				t.Fatalf("errors.Is(%v, ErrChunkTimedOut) = %v, want %v", err, got, tc.wantTimedOut)
			}
			if got := assigns.Load(); got != tc.wantAssigns {
				t.Errorf("%d assigns, want %d", got, tc.wantAssigns)
			}
			// Every assign must run under a deadline whenever the chunk or its
			// caller has one, so the filer's own retries stop with it.
			if wantDeadlines := map[bool]int32{true: assigns.Load(), false: 0}[tc.chunkTimeout > 0 || tc.callerWait > 0]; deadlines.Load() != wantDeadlines {
				t.Errorf("%d of %d assigns carried a deadline, want %d", deadlines.Load(), assigns.Load(), wantDeadlines)
			}
			switch {
			case tc.chunkTimeout > 0 && tc.callerWait == 0:
				if elapsed > tc.chunkTimeout+assignTakes/2 {
					t.Errorf("chunk took %v, its bound is %v", elapsed, tc.chunkTimeout)
				}
			case tc.chunkTimeout == 0:
				if elapsed < 2*assignTakes {
					t.Errorf("unbounded chunk ended after %v, before its second assign could", elapsed)
				}
			}
		})
	}
}

// The chunk bound stops one chunk's waits adding up; it must not cut a write
// the body deadline still allows. A chunk whose write alone needs longer than
// ChunkTimeout at the minimum body rate (a large -maxMB) gets the body
// deadline as its bound, and a smaller one keeps ChunkTimeout.
func TestChunkTimeoutLeavesALargeChunkItsBodyDeadline(t *testing.T) {
	setUploadBodyMinWait(t, 0)
	const (
		chunkTimeout = 50 * time.Millisecond
		writeTakes   = 200 * time.Millisecond
	)
	for _, tc := range []struct {
		name         string
		size         int
		assignTakes  time.Duration
		wantTimedOut bool
	}{
		// 512 KiB at 1 MiB/s: a 500ms body deadline, past the write.
		{"write needs longer than the bound", 512 * 1024, 0, false},
		// The assign and the write together take longer than the body
		// deadline, which bounds the write alone.
		{"slow assign before such a write", 512 * 1024, 400 * time.Millisecond, false},
		// 4 KiB: a 3ms body deadline, so ChunkTimeout stays the bound.
		{"write fits the bound", 4 * 1024, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if bodyDeadline := uploadBodyDeadline(int64(tc.size)); (bodyDeadline > writeTakes) == tc.wantTimedOut {
				t.Fatalf("body deadline of %d bytes is %v; the case needs it on the other side of %v", tc.size, bodyDeadline, writeTakes)
			}
			assign := func(ctx context.Context, count int, expectedDataSize uint64) (*VolumeAssignRequest, *AssignResult, error) {
				select {
				case <-time.After(tc.assignTakes):
				case <-ctx.Done():
					return nil, nil, ctx.Err()
				}
				return nil, &AssignResult{Fid: "1,0a0b0c0d", Url: "127.0.0.1:1", Count: 1}, nil
			}
			write := func(ctx context.Context, data []byte, option *UploadOption) (*UploadResult, error) {
				select {
				case <-time.After(writeTakes):
					return &UploadResult{Size: uint32(len(data))}, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}

			result, err := UploadReaderInChunks(context.Background(), bytes.NewReader(make([]byte, tc.size)), &ChunkedUploadOption{
				ChunkSize:    int32(tc.size),
				ChunkTimeout: chunkTimeout,
				AssignFunc:   assign,
				UploadFunc:   write,
			})

			if got := errors.Is(err, ErrChunkTimedOut); got != tc.wantTimedOut {
				t.Fatalf("errors.Is(%v, ErrChunkTimedOut) = %v, want %v", err, got, tc.wantTimedOut)
			}
			if !tc.wantTimedOut && (err != nil || len(result.FileChunks) != 1) {
				t.Fatalf("write the body deadline allows: err %v, result %+v", err, result)
			}
		})
	}
}

// lateAnswerClient is a volume server for the chunk loop's writes. It fails
// the first quickFailures writes with a 500 at once, and answers the next one
// only after its request's context has ended: with lateStatus, a failure the
// server decided before the deadline but that is read after it, or, when
// lateStatus is 0, with no answer, the deadline having cut the write.
type lateAnswerClient struct {
	quickFailures int32
	lateStatus    int
	posts         atomic.Int32
}

func (c *lateAnswerClient) Do(req *http.Request) (*http.Response, error) {
	_, _ = io.Copy(io.Discard, req.Body)
	code := http.StatusInternalServerError
	if c.posts.Add(1) > c.quickFailures {
		<-req.Context().Done()
		if c.lateStatus == 0 {
			return nil, req.Context().Err()
		}
		code = c.lateStatus
	}
	return &http.Response{
		StatusCode: code,
		Header:     http.Header{},
		Body:       io.NopCloser(strings.NewReader(fmt.Sprintf(`{"error":"volume answered %d"}`, code))),
	}, nil
}

// A chunk is out of time only when its deadline cut the step that failed
// last. A failure the volume server answered stays that failure, also when the
// deadline passed before the chunk loop read it: a 4xx the loop does not
// retry, and a 500 it would, on the last attempt or before it: there is no time
// left for a reassign, whose failure would hide the answer. The writes go through the real
// uploader, whose own retry loop must not turn such an answer into the
// context's error either.
func TestChunkTimeoutTagsOnlyAWriteTheDeadlineCut(t *testing.T) {
	// A 4 KiB chunk's write then needs a few milliseconds at the minimum body
	// rate, so ChunkTimeout bounds it.
	setUploadBodyMinWait(t, 0)
	for _, tc := range []struct {
		name          string
		quickFailures int32 // writes failed with a 500 at once, each followed by a reassign
		lateStatus    int   // what the write the deadline overtakes answers; 0: nothing
		wantTimedOut  bool
	}{
		{"deadline cuts the write", 0, 0, true},
		{"4xx read after the deadline", 0, http.StatusBadRequest, false},
		{"500 on an earlier attempt read after the deadline", 0, http.StatusInternalServerError, false},
		{"500 on the last attempt read after the deadline", chunkAssignAttempts - 1, http.StatusInternalServerError, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &lateAnswerClient{quickFailures: tc.quickFailures, lateStatus: tc.lateStatus}
			useGlobalUploaderClient(t, client)
			var assigns atomic.Int32
			_, err := UploadReaderInChunks(context.Background(), bytes.NewReader(make([]byte, 4096)), &ChunkedUploadOption{
				ChunkSize:    8 * 1024,
				ChunkTimeout: 100 * time.Millisecond,
				AssignFunc: func(ctx context.Context, count int, expectedDataSize uint64) (*VolumeAssignRequest, *AssignResult, error) {
					n := assigns.Add(1)
					if err := ctx.Err(); err != nil {
						return nil, nil, err
					}
					return nil, &AssignResult{Fid: fmt.Sprintf("%d,0a0b0c0d", n), Url: "127.0.0.1:1", Count: 1}, nil
				},
			})
			pendingChunkCleanups.Wait(time.Minute)

			if err == nil {
				t.Fatal("upload succeeded against a volume that fails every write")
			}
			if got := errors.Is(err, ErrChunkTimedOut); got != tc.wantTimedOut {
				t.Fatalf("errors.Is(%v, ErrChunkTimedOut) = %v, want %v", err, got, tc.wantTimedOut)
			}
			var se *uploadStatusError
			switch {
			case tc.lateStatus == 0:
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("want the chunk deadline as the cause, got %v", err)
				}
			case !errors.As(err, &se) || se.StatusCode != tc.lateStatus:
				t.Errorf("want the volume's %d as the cause, got %v", tc.lateStatus, err)
			}
			// No reassign follows the last write: it is not retried, or the
			// chunk has no attempt or no time left.
			if got, want := assigns.Load(), tc.quickFailures+1; got != want {
				t.Errorf("%d assigns, want %d", got, want)
			}
			if got, want := client.posts.Load(), tc.quickFailures+1; got != want {
				t.Errorf("%d writes, want %d", got, want)
			}
		})
	}
}

// cutByDeadline tells the shapes in which a deadline ends a write or an
// assign from answers that came back before it.
func TestChunkTimeoutCutByDeadline(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"context's own error", fmt.Errorf("assign volume: %w", context.DeadlineExceeded), true},
		{"assign RPC's deadline status", fmt.Errorf("assign volume: %w", status.Error(codes.DeadlineExceeded, "context deadline exceeded")), true},
		{"500 answered", &uploadStatusError{StatusCode: http.StatusInternalServerError, err: errors.New("failed to write to replicas")}, false},
		{"500 whose body read the deadline cut", &uploadStatusError{StatusCode: http.StatusInternalServerError, err: fmt.Errorf("read response body: %w", context.DeadlineExceeded)}, false},
		{"assign RPC failed otherwise", fmt.Errorf("assign volume: %w", status.Error(codes.Unavailable, "connection refused")), false},
		{"filer's answer", fmt.Errorf("assign volume: %w", filer_pb.AssignVolumeResponseError(&filer_pb.AssignVolumeResponse{Error: "no writable volumes"})), false},
		{"caller went away", context.Canceled, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := cutByDeadline(tc.err); got != tc.want {
				t.Fatalf("cutByDeadline(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}
