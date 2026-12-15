package operation

import (
	"bytes"
	"context"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

// A gateway counts an upload's charge against its upload budget, so the
// upload must hold no more chunks at once than it was charged for.
func TestChunkedUploadHoldsNoMoreChunksThanCharged(t *testing.T) {
	const chunk = 64 << 10
	for _, tc := range []struct {
		name string
		ctx  context.Context
		want int
	}{
		{"charged one chunk", util.WithUploadCharge(context.Background(), chunk), 1},
		{"charged two chunks", util.WithUploadCharge(context.Background(), 2*chunk), 2},
		{"no charge recorded", context.Background(), util.MaxChunkBuffers},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			inFlight, most := 0, 0
			upload := func(ctx context.Context, data []byte, option *UploadOption) (*UploadResult, error) {
				mu.Lock()
				inFlight++
				most = max(most, inFlight)
				mu.Unlock()
				time.Sleep(20 * time.Millisecond)
				mu.Lock()
				inFlight--
				mu.Unlock()
				return &UploadResult{Size: uint32(len(data))}, nil
			}
			assign := func(ctx context.Context, count int, expectedDataSize uint64) (*VolumeAssignRequest, *AssignResult, error) {
				return nil, &AssignResult{Fid: "3,01637037d6", Url: "volume:8080", Count: 1}, nil
			}
			result, err := UploadReaderInChunks(tc.ctx, bytes.NewReader(make([]byte, 8*chunk)), &ChunkedUploadOption{
				ChunkSize:  chunk,
				AssignFunc: assign,
				UploadFunc: upload,
			})
			if err != nil {
				t.Fatalf("upload: %v", err)
			}
			if len(result.FileChunks) != 8 {
				t.Fatalf("%d chunks stored, want 8", len(result.FileChunks))
			}
			if most != tc.want {
				t.Fatalf("held %d chunks at once, want %d", most, tc.want)
			}
		})
	}
}
