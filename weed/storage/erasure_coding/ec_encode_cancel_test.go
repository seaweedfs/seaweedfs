package erasure_coding

import (
	"context"
	"errors"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
)

// canceledAfter is done after its Err method was called the given number of times.
type canceledAfter struct {
	context.Context
	calls int
}

func (c *canceledAfter) Err() error {
	if c.calls == 0 {
		return context.Canceled
	}
	c.calls--
	return nil
}

func TestWriteEcFilesContextStopsWhenCanceled(t *testing.T) {
	const batch = 256 * 1024 // the number of bytes that one batch adds to each shard
	base := filepath.Join(t.TempDir(), "1")
	data := make([]byte, 8*batch*DataShardsCount)
	rand.New(rand.NewSource(1)).Read(data)
	if err := os.WriteFile(base+".dat", data, 0644); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name    string
		batches int
	}{
		{"before the first batch", 0},
		{"during the encoding", 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &canceledAfter{context.Background(), tc.batches}
			protection, err := WriteEcFilesContext(ctx, base, NewDefaultECContext("", 0))
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("got error %v, want %v", err, context.Canceled)
			}
			if protection != nil {
				t.Fatal("a canceled encoding returned checksums")
			}
			for shard := 0; shard < TotalShardsCount; shard++ {
				info, err := os.Stat(base + ToExt(shard))
				if err != nil {
					t.Fatal(err)
				}
				if want := int64(tc.batches * batch); info.Size() != want {
					t.Fatalf("shard %d has %d bytes, want %d", shard, info.Size(), want)
				}
			}
		})
	}
}
