package images

import (
	"bytes"
	"context"
	"fmt"
	"image"
	"io"

	"golang.org/x/sync/semaphore"
)

// maxDecodePixels bounds the picture that is decoded for a transformation. A
// larger one is stored and served as it is.
const maxDecodePixels = 1 << 26

// maxHeaderBytes bounds what may come before the size in an image file.
const maxHeaderBytes = 16 << 20

// Pictures are decoded at the same time up to a sum of maxDecodePixels, so the
// largest one gets its turn. Those of up to smallDecodePixels, such as photos of
// most cameras, have a sum of their own and do not wait for larger ones.
const smallDecodePixels = 1 << 24

var (
	smallDecodes = semaphore.NewWeighted(maxDecodePixels)
	largeDecodes = semaphore.NewWeighted(maxDecodePixels)
)

// decodeImage checks the size in the header before decoding: the decoders
// allocate for it up front, and running out of memory cannot be recovered from.
//
// It waits for its turn until ctx ends. The caller calls done when it no longer
// needs the picture or what it made of it.
func decodeImage(ctx context.Context, r io.ReadSeeker) (img image.Image, done func(), err error) {
	var header bytes.Buffer
	config, _, err := image.DecodeConfig(io.TeeReader(io.LimitReader(r, maxHeaderBytes), &header))
	if err != nil {
		return nil, nil, err
	}
	pixels := int64(config.Width) * int64(config.Height)
	if pixels > maxDecodePixels {
		return nil, nil, fmt.Errorf("image of %dx%d pixels is too large to decode", config.Width, config.Height)
	}
	decodes := largeDecodes
	if pixels <= smallDecodePixels {
		decodes = smallDecodes
	}
	source := io.MultiReader(&header, r)
	if !decodes.TryAcquire(pixels) {
		// Keep neither the header nor a connection to a chunk of the file meanwhile.
		if _, err = r.Seek(0, io.SeekStart); err != nil {
			return nil, nil, err
		}
		source, header = r, bytes.Buffer{}
		if err = decodes.Acquire(ctx, pixels); err != nil {
			return nil, nil, err
		}
	}
	done = func() { decodes.Release(pixels) }
	defer func() {
		if img == nil { // also when a decoder panics
			done()
		}
	}()
	img, _, err = image.Decode(source)
	return img, done, err
}
