package azure

import (
	"errors"
	"math"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blockblob"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
)

func TestBlockSizeHoldsTheWholeFile(t *testing.T) {
	const largest = blockblob.MaxBlocks * maxBlockSize
	for _, size := range []uint64{0, 1, blockblob.MaxBlocks * defaultBlockSize, blockblob.MaxBlocks*defaultBlockSize + 1, 1 << 40, largest} {
		blockSize, err := uploadBlockSize(size)
		if err != nil || blockSize < defaultBlockSize || blockSize > maxBlockSize || uint64(blockSize)*blockblob.MaxBlocks < size {
			t.Errorf("%d bytes: blocks of %d, %v", size, blockSize, err)
		}
	}
	for _, size := range []uint64{largest + 1, math.MaxUint64} {
		if _, err := uploadBlockSize(size); !errors.Is(err, remote_storage.ErrFileTooLarge) {
			t.Errorf("%d bytes: %v", size, err)
		}
	}
}
