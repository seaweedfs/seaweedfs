package sequence

import (
	"encoding/hex"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/stretchr/testify/assert"
)

func TestSequencer(t *testing.T) {
	seq, err := NewSnowflakeSequencer("for_test", 1)
	assert.Equal(t, nil, err)
	last := uint64(0)
	bytes := make([]byte, types.NeedleIdSize)
	for i := 0; i < 100; i++ {
		next := seq.NextFileId(1)
		types.NeedleIdToBytes(bytes, types.NeedleId(next))
		println(hex.EncodeToString(bytes))
		if last == next {
			t.Errorf("last %d next %d", last, next)
		}
		last = next
	}

}

func TestSnowflakeBatchesDoNotOverlap(t *testing.T) {
	seq, err := NewSnowflakeSequencer("for_test", 1)
	assert.NoError(t, err)
	end := uint64(0)
	for i := 0; i < 100; i++ {
		first := seq.NextFileId(10)
		if first < end {
			t.Fatalf("batch %d starts at %x, but the one before it has the ids up to %x", i, first, end)
		}
		end = first + 10
	}
}
