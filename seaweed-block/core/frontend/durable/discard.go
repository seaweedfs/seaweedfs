package durable

import (
	"context"

	"github.com/seaweedfs/seaweed-block/core/frontend"
)

var _ frontend.Discarder = (*StorageBackend)(nil)

// DiscardUnit is the size of a chunk when the volume gives space back.
func (b *StorageBackend) DiscardUnit() uint32 { return b.discardUnit }

// Discard writes zeros to every whole chunk inside ranges. A chunk that the
// checkpoint coverage knows to be zero is left out: it was zero at a moment
// during the command.
func (b *StorageBackend) Discard(ctx context.Context, ranges []frontend.ByteRange) (err error) {
	defer b.io.discard.begin(ctx).end(nil, &err)
	first := int64(-1) // for the log
	if len(ranges) > 0 {
		first = int64(ranges[0].Offset)
	}
	_, err = b.writeCommand(ctx, "Discard", first, func(ctx context.Context) (written int, err error) {
		known, _ := b.storage.(interface{ KnownZeroChunk(uint64) bool })
		unit := uint64(b.discardUnit)
		if unit == 0 {
			return 0, nil
		}
		var zeros []byte
		for _, r := range ranges {
			for c := (r.Offset + unit - 1) / unit; (c+1)*unit <= r.Offset+r.Length; c++ {
				if known != nil && known.KnownZeroChunk(c) {
					continue
				}
				if zeros == nil {
					zeros = make([]byte, unit)
				}
				b.profile.recordBackendWriteRequest(len(zeros))
				n, err := b.writeBytes(ctx, int64(c*unit), zeros)
				written += n
				if err != nil {
					return written, err
				}
			}
		}
		return written, nil
	})
	return err
}
