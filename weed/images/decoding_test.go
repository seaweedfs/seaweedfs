package images

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"image"
	"image/jpeg"
	"image/png"
	"io"
	"strings"
	"testing"
)

// pngDeclaring is an 8x4 PNG whose header names another size.
func pngDeclaring(t *testing.T, width, height uint32) []byte {
	var buf bytes.Buffer
	if err := png.Encode(&buf, image.NewGray(image.Rect(0, 0, 8, 4))); err != nil {
		t.Fatal(err)
	}
	data := buf.Bytes()
	binary.BigEndian.PutUint32(data[16:], width)
	binary.BigEndian.PutUint32(data[20:], height)
	binary.BigEndian.PutUint32(data[29:], crc32.ChecksumIEEE(data[12:29]))
	return data
}

// jpegDeclaring is an 8x4 JPEG with orientation 6 whose header names another size.
func jpegDeclaring(t *testing.T, width, height uint16) []byte {
	data := jpegWithOrientation(t, image.NewRGBA(image.Rect(0, 0, 8, 4)), rightSideTop)
	sof := data[bytes.Index(data, []byte{0xff, 0xc0}):]
	binary.BigEndian.PutUint16(sof[5:], height)
	binary.BigEndian.PutUint16(sof[7:], width)
	return data
}

// webpDeclaring is the start of a WebP whose canvas has the given size.
func webpDeclaring(width, height uint32) []byte {
	data := []byte("RIFF\x16\x00\x00\x00WEBPVP8X\x0a\x00\x00\x00\x00\x00\x00\x00")
	for _, side := range []uint32{width - 1, height - 1} {
		data = append(data, byte(side), byte(side>>8), byte(side>>16))
	}
	return data
}

func TestOversizedImagesAreKept(t *testing.T) {
	var whole bytes.Buffer
	encoder := png.Encoder{CompressionLevel: png.BestSpeed}
	if err := encoder.Encode(&whole, image.NewGray(image.Rect(0, 0, 8193, 8192))); err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string][]byte{
		"whole png":      whole.Bytes(),
		"png":            pngDeclaring(t, 8193, 8192),
		"png one row":    pngDeclaring(t, maxDecodePixels+1, 1),
		"png one column": pngDeclaring(t, 1, maxDecodePixels+1),
		"jpeg":           jpegDeclaring(t, 8193, 8192),
		"gif":            []byte("GIF89a\x01\x20\x00\x20\x00\x00\x00"),
		"webp":           webpDeclaring(8193, 8192),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := decodeImage(bytes.NewReader(data)); err == nil || !strings.Contains(err.Error(), "too large") {
				t.Fatalf("decode: %v", err)
			}
			if !bytes.Equal(FixJpgOrientation(data), data) {
				t.Error("the orientation fix changed the data")
			}
			resized, _, _ := Resized(".png", bytes.NewReader(data), 1, 0, "")
			if got, err := io.ReadAll(resized); err != nil || !bytes.Equal(got, data) {
				t.Errorf("resized to %d bytes, want the %d stored ones (%v)", len(got), len(data), err)
			}
			cropped, _ := Cropped(".png", bytes.NewReader(data), 0, 0, 1, 1)
			if got, err := io.ReadAll(cropped); err != nil || !bytes.Equal(got, data) {
				t.Errorf("cropped to %d bytes, want the %d stored ones (%v)", len(got), len(data), err)
			}
		})
	}
	if _, err := decodeImage(bytes.NewReader(pngDeclaring(t, 8, 4))); err != nil {
		t.Errorf("decode within the bound: %v", err)
	}
	config, err := jpeg.DecodeConfig(bytes.NewReader(FixJpgOrientation(jpegDeclaring(t, 8, 4))))
	if err != nil || config.Width != 4 || config.Height != 8 {
		t.Errorf("oriented to %dx%d (%v), want 4x8", config.Width, config.Height, err)
	}
}
