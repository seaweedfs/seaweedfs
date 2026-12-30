package erasure_coding

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// The admin cancels a job that exceeds its execution timeout. The worker must not
// finish the encoding first.
func TestGenerateEcShardsLocallyStopsWhenCanceled(t *testing.T) {
	dir := t.TempDir()
	localFiles := map[string]string{"dat": filepath.Join(dir, "1.dat"), "idx": filepath.Join(dir, "1.idx")}
	require.NoError(t, os.WriteFile(localFiles["dat"], make([]byte, 1<<20), 0644))
	require.NoError(t, os.WriteFile(localFiles["idx"], nil, 0644))
	task := NewErasureCodingTask("canceled", "127.0.0.1:1", 1, "", nil)

	ctx, cancel := context.WithCancel(context.Background())
	_, err := task.generateEcShardsLocally(ctx, localFiles, dir)
	require.NoError(t, err)

	cancel()
	_, err = task.generateEcShardsLocally(ctx, localFiles, dir)
	require.ErrorIs(t, err, context.Canceled)
}
