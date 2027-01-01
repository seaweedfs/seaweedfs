package images

import (
	"bytes"
	"fmt"
	"image"
	"io"
)

// maxDecodePixels bounds the picture that is decoded for a transformation. A
// larger one is stored and served as it is.
const maxDecodePixels = 1 << 26

// maxHeaderBytes bounds what may come before the size in an image file.
const maxHeaderBytes = 16 << 20

// decodeImage checks the size in the header before decoding: the decoders
// allocate for it up front, and running out of memory cannot be recovered from.
func decodeImage(r io.Reader) (image.Image, error) {
	var header bytes.Buffer
	config, _, err := image.DecodeConfig(io.TeeReader(io.LimitReader(r, maxHeaderBytes), &header))
	if err != nil {
		return nil, err
	}
	if int64(config.Width)*int64(config.Height) > maxDecodePixels {
		return nil, fmt.Errorf("image of %dx%d pixels is too large to decode", config.Width, config.Height)
	}
	img, _, err := image.Decode(io.MultiReader(&header, r))
	return img, err
}
