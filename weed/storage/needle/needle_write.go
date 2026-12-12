package needle

import (
	"fmt"
	"math"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	. "github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/buffer_pool"
)

// MaxNeedleDataSize leaves room under the int32 record Size for a needle's
// name, mime, pairs and fixed fields at their largest.
const MaxNeedleDataSize = 1<<31 - 1<<20

func (n *Needle) checkDataSize() error {
	if len(n.Data) > MaxNeedleDataSize {
		return fmt.Errorf("needle %s has %d data bytes, over the %d a needle can hold", n.Id, len(n.Data), MaxNeedleDataSize)
	}
	return nil
}

// checkRecordSize refuses a record whose Size, with the header, checksum and
// timestamp around it, overflows the int32 PaddingLength computes in.
func (n *Needle) checkRecordSize(version Version) error {
	fixed := int64(NeedleHeaderSize + NeedleChecksumSize)
	if version == Version3 {
		fixed += TimestampSize
	}
	if len(n.Data) > math.MaxInt32 || n.Size < 0 || fixed+int64(n.Size) > math.MaxInt32 {
		return fmt.Errorf("needle %s has %d data bytes, too many for a record", n.Id, len(n.Data))
	}
	return nil
}

func (n *Needle) Append(w backend.BackendStorageFile, version Version) (offset uint64, size Size, actualSize int64, err error) {
	end, _, e := w.GetStat()
	if e != nil {
		err = fmt.Errorf("Cannot Read Current Volume Position: %w", e)
		return
	}
	offset = uint64(end)
	if offset >= MaxPossibleVolumeSize && len(n.Data) != 0 {
		err = fmt.Errorf("Volume Size %d Exceeded %d", offset, MaxPossibleVolumeSize)
		return
	}
	bytesBuffer := buffer_pool.SyncPoolGetBuffer()
	defer func() {
		if err != nil {
			if te := w.Truncate(end); te != nil {
				// handle error or log
			}
		}
		buffer_pool.SyncPoolPutBuffer(bytesBuffer)
	}()

	size, actualSize, err = writeNeedleByVersion(version, n, offset, bytesBuffer)
	if err != nil {
		return
	}

	_, err = w.WriteAt(bytesBuffer.Bytes(), int64(offset))
	if err != nil {
		err = fmt.Errorf("failed to write %d bytes to %s at offset %d: %w", actualSize, w.Name(), offset, err)
	}

	return offset, size, actualSize, err
}

func WriteNeedleBlob(w backend.BackendStorageFile, dataSlice []byte, size Size, appendAtNs uint64, version Version) (offset uint64, err error) {

	if end, _, e := w.GetStat(); e == nil {
		defer func(w backend.BackendStorageFile, off int64) {
			if err != nil {
				if te := w.Truncate(end); te != nil {
					glog.V(0).Infof("Failed to truncate %s back to %d with error: %v", w.Name(), end, te)
				}
			}
		}(w, end)
		offset = uint64(end)
	} else {
		err = fmt.Errorf("Cannot Read Current Volume Position: %v", e)
		return
	}

	if version == Version3 {
		// compute byte offset as int to compare and slice correctly
		tsOffset := int(NeedleHeaderSize) + int(size) + NeedleChecksumSize
		// Ensure dataSlice has enough capacity for the timestamp
		if tsOffset < 0 {
			err = fmt.Errorf("invalid needle size %d results in negative timestamp offset %d", size, tsOffset)
			return
		}
		if tsOffset+TimestampSize > len(dataSlice) {
			err = fmt.Errorf("needle blob buffer too small: need %d bytes, have %d", tsOffset+TimestampSize, len(dataSlice))
			return
		}
		util.Uint64toBytes(dataSlice[tsOffset:tsOffset+TimestampSize], appendAtNs)
	}

	if err == nil {
		_, err = w.WriteAt(dataSlice, int64(offset))
	}

	return

}
