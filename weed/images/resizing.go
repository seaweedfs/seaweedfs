package images

import (
	"bytes"
	"context"
	"image"
	"image/gif"
	"image/jpeg"
	"image/png"
	"io"

	"github.com/cognusion/imaging"

	"github.com/seaweedfs/seaweedfs/weed/glog"

	_ "golang.org/x/image/webp"
)

func Resized(ctx context.Context, ext string, read io.ReadSeeker, width, height int, mode string) (resized io.ReadSeeker, w int, h int) {
	if width == 0 && height == 0 {
		return read, 0, 0
	}
	srcImage, done, err := decodeImage(ctx, read)
	if err == nil {
		defer done()
		bounds := srcImage.Bounds()
		var dstImage *image.NRGBA
		if bounds.Dx() > width && width != 0 || bounds.Dy() > height && height != 0 {
			if width == 0 || height == 0 {
				// one side makes no box to fit or fill, and Resize scales the other
				mode = ""
			}
			switch mode {
			case "fit":
				dstImage = imaging.Fit(srcImage, width, height, imaging.Lanczos)
			case "fill":
				dstImage = fillImage(srcImage, width, height)
			default:
				if width == height && bounds.Dx() != bounds.Dy() {
					dstImage = fillImage(srcImage, width, height)
				} else {
					dstImage = imaging.Resize(srcImage, min(width, bounds.Dx()), min(height, bounds.Dy()), imaging.Lanczos)
				}
			}
		} else {
			read.Seek(0, 0)
			return read, bounds.Dx(), bounds.Dy()
		}
		var buf bytes.Buffer
		switch ext {
		case ".png":
			png.Encode(&buf, dstImage)
		case ".jpg", ".jpeg":
			jpeg.Encode(&buf, dstImage, nil)
		case ".gif":
			gif.Encode(&buf, dstImage, nil)
		case ".webp":
			// Webp does not have golang encoder.
			png.Encode(&buf, dstImage)
		}
		return bytes.NewReader(buf.Bytes()), dstImage.Bounds().Dx(), dstImage.Bounds().Dy()
	} else {
		glog.Error(err)
		read.Seek(0, 0)
	}
	return read, 0, 0
}

// fillImage crops the center of src to the box's aspect ratio and scales the
// crop down to the box, never up, so no step is larger than the source.
func fillImage(src image.Image, width, height int) *image.NRGBA {
	srcW, srcH := src.Bounds().Dx(), src.Bounds().Dy()
	cropW, cropH := srcW, srcH
	if float64(srcW)*float64(height) < float64(srcH)*float64(width) {
		cropH = max(1, int(float64(srcW)*float64(height)/float64(width)+0.5))
	} else {
		cropW = max(1, int(float64(srcH)*float64(width)/float64(height)+0.5))
	}
	cropped := imaging.CropCenter(src, cropW, cropH)
	if cropW <= width && cropH <= height {
		return cropped
	}
	return imaging.Resize(cropped, width, height, imaging.Lanczos)
}
