package filer

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// leavingReader is the writer of a reader that leaves with the first bytes.
type leavingReader struct {
	leave context.CancelFunc
}

func (w leavingReader) Write(p []byte) (int, error) {
	w.leave()
	return len(p), nil
}

func TestStreamOfAHoleEndsWithItsReader(t *testing.T) {
	lookup := &mockMasterClientForBenchmark{urls: map[string][]string{"3,0100000001": {"http://127.0.0.1:1/3,0100000001"}}}
	jwt := func(string) string { return "" }
	for name, chunks := range map[string][]*filer_pb.FileChunk{
		"a hole at the end":   nil,
		"a hole before chunk": {{FileId: "3,0100000001", Offset: 1 << 59, Size: 1}},
	} {
		for _, prefetch := range []int{0, 4} {
			t.Run(name, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				stream, err := PrepareStreamContentWithPrefetch(ctx, lookup, jwt, chunks, 0, 1<<60, 0, prefetch)
				require.NoError(t, err)
				require.ErrorIs(t, stream(leavingReader{cancel}), context.Canceled)
			})
		}
	}
}
