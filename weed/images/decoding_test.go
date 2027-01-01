package images

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"image"
	"image/jpeg"
	"image/png"
	"io"
	"strings"
	"testing"

	"golang.org/x/sync/semaphore"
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
			if _, _, err := decodeImage(t.Context(), bytes.NewReader(data)); err == nil || !strings.Contains(err.Error(), "too large") {
				t.Fatalf("decode: %v", err)
			}
			if oriented, err := FixJpgOrientation(t.Context(), data); err != nil || !bytes.Equal(oriented, data) {
				t.Error("the orientation fix changed the data")
			}
			resized, _, _ := Resized(t.Context(), ".png", bytes.NewReader(data), 1, 0, "")
			if got, err := io.ReadAll(resized); err != nil || !bytes.Equal(got, data) {
				t.Errorf("resized to %d bytes, want the %d stored ones (%v)", len(got), len(data), err)
			}
			cropped, _ := Cropped(t.Context(), ".png", bytes.NewReader(data), 0, 0, 1, 1)
			if got, err := io.ReadAll(cropped); err != nil || !bytes.Equal(got, data) {
				t.Errorf("cropped to %d bytes, want the %d stored ones (%v)", len(got), len(data), err)
			}
		})
	}
	if _, done, err := decodeImage(t.Context(), bytes.NewReader(pngDeclaring(t, 8, 4))); err != nil {
		t.Errorf("decode within the bound: %v", err)
	} else {
		done()
	}
	oriented, err := FixJpgOrientation(t.Context(), jpegDeclaring(t, 8, 4))
	if err != nil {
		t.Fatal(err)
	}
	config, err := jpeg.DecodeConfig(bytes.NewReader(oriented))
	if err != nil || config.Width != 4 || config.Height != 8 {
		t.Errorf("oriented to %dx%d (%v), want 4x8", config.Width, config.Height, err)
	}
}

// rewound tells when the reader goes back to its start, as it does before a wait.
type rewound struct {
	*bytes.Reader
	again chan struct{}
}

func (r rewound) Seek(offset int64, whence int) (int64, error) {
	close(r.again)
	return r.Reader.Seek(offset, whence)
}

func TestDecodesWaitForTheirTurn(t *testing.T) {
	large := jpegWithOrientation(t, image.NewGray(image.Rect(0, 0, 4104, 4096)), rightSideTop)
	small := jpegWithOrientation(t, image.NewGray(image.Rect(0, 0, 8, 4)), rightSideTop)
	if !largeDecodes.TryAcquire(maxDecodePixels) {
		t.Fatal("a decode is under way")
	}

	if fixed, err := FixJpgOrientation(t.Context(), small); err != nil || bytes.Equal(fixed, small) {
		t.Errorf("a small picture was not fixed while a large one is decoded: %v", err)
	}

	gone, leave := context.WithCancel(t.Context())
	type result struct {
		done func()
		err  error
	}
	decode := func(ctx context.Context) (waiting chan struct{}, results chan result) {
		waiting, results = make(chan struct{}), make(chan result, 1)
		go func() {
			_, done, err := decodeImage(ctx, rewound{bytes.NewReader(large), waiting})
			results <- result{done, err}
		}()
		return
	}
	waiting, left := decode(gone)
	<-waiting
	nextWaiting, next := decode(t.Context())
	<-nextWaiting
	leave()
	if r := <-left; !errors.Is(r.err, context.Canceled) {
		t.Errorf("the request whose client left: %v", r.err)
	}
	if _, err := FixJpgOrientation(gone, large); !errors.Is(err, context.Canceled) {
		t.Errorf("an upload whose client left is not to be stored: %v", err)
	}
	select {
	case r := <-next:
		t.Fatalf("decoded out of turn: %v", r.err)
	default:
	}

	largeDecodes.Release(maxDecodePixels)
	r := <-next
	if r.err != nil {
		t.Fatal(r.err)
	}
	if largeDecodes.TryAcquire(maxDecodePixels) {
		t.Error("a picture in use does not count")
	}
	r.done()

	// Nothing keeps its turn, whatever became of the picture.
	broken := pngDeclaring(t, 4104, 4096)
	Resized(t.Context(), ".png", bytes.NewReader(broken), 1, 1, "")
	Resized(t.Context(), ".png", bytes.NewReader(large), 8, 0, "")
	Resized(t.Context(), ".png", bytes.NewReader(large), 8192, 0, "")
	Cropped(t.Context(), ".png", bytes.NewReader(large), 0, 0, 8, 8)
	Cropped(t.Context(), ".png", bytes.NewReader(large), 0, 0, 8192, 8)
	for name, decodes := range map[string]*semaphore.Weighted{"small": smallDecodes, "large": largeDecodes} {
		if !decodes.TryAcquire(maxDecodePixels) {
			t.Errorf("the turn of a %s picture was not given back", name)
			continue
		}
		decodes.Release(maxDecodePixels)
	}
}
