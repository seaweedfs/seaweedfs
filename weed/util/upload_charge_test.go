package util

import (
	"context"
	"testing"
)

func TestChunkBuffersFollowTheCharge(t *testing.T) {
	const chunk = 8 << 20
	for _, tc := range []struct {
		name string
		ctx  context.Context
		want int
	}{
		{"no charge recorded", context.Background(), MaxChunkBuffers},
		{"one chunk (an unknown length)", WithUploadCharge(context.Background(), chunk), 1},
		{"less than a chunk (a small body)", WithUploadCharge(context.Background(), 1000), 1},
		{"two and a half chunks", WithUploadCharge(context.Background(), 5*chunk/2), 2},
		{"more than four chunks", WithUploadCharge(context.Background(), 10*chunk), MaxChunkBuffers},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := ChunkBuffers(tc.ctx, chunk); got != tc.want {
				t.Fatalf("ChunkBuffers = %d, want %d", got, tc.want)
			}
		})
	}
	if got := ChunkBuffers(WithUploadCharge(context.Background(), chunk), 0); got != MaxChunkBuffers {
		t.Fatalf("ChunkBuffers with no chunk size = %d, want %d", got, MaxChunkBuffers)
	}
}
