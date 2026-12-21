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
