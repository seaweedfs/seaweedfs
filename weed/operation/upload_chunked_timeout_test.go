package operation

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"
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
