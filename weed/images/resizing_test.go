package images

import (
	"bytes"
	"fmt"
	"image"
	"image/png"
	"os"
	"runtime"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestResizing(t *testing.T) {
	fname := "sample2.webp"

	dat, _ := os.ReadFile(fname)

	resized, _, _ := Resized(".webp", bytes.NewReader(dat), 100, 30, "")
	buf := new(bytes.Buffer)
	buf.ReadFrom(resized)

	util.WriteFile("resized1.png", buf.Bytes(), 0644)

	os.Remove("resized1.png")

}

// A width or a height alone scales the other side with it, whatever the mode.
func TestResizedByOneSide(t *testing.T) {
	var src bytes.Buffer
	if err := png.Encode(&src, image.NewNRGBA(image.Rect(0, 0, 200, 100))); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ width, height, wantWidth, wantHeight int }{
		{50, 0, 50, 25},
		{0, 50, 100, 50},
		{300, 0, 200, 100},
	} {
		for _, mode := range []string{"", "fit", "fill"} {
			t.Run(fmt.Sprintf("width=%d,height=%d,mode=%s", tc.width, tc.height, mode), func(t *testing.T) {
				resized, w, h := Resized(".png", bytes.NewReader(src.Bytes()), tc.width, tc.height, mode)
				config, err := png.DecodeConfig(resized)
				if err != nil {
					t.Fatalf("not an image: %v", err)
				}
				if config.Width != tc.wantWidth || config.Height != tc.wantHeight || w != config.Width || h != config.Height {
					t.Errorf("got a %dx%d image, reported as %dx%d, want %dx%d", config.Width, config.Height, w, h, tc.wantWidth, tc.wantHeight)
				}
			})
		}
	}
}

// Both sides make a box, and no side comes out longer than the source's longer side.
func TestResizedByBothSides(t *testing.T) {
	var src bytes.Buffer
	if err := png.Encode(&src, image.NewNRGBA(image.Rect(0, 0, 200, 100))); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		width, height         int
		mode                  string
		wantWidth, wantHeight int
	}{
		{150, 150, "", 150, 150},
		{150, 150, "fill", 150, 150},
		{150, 150, "fit", 150, 75},
		{100, 80, "", 100, 80},
		{100, 80, "fill", 100, 80},
		{100, 80, "fit", 100, 50},
		{100000, 99, "", 200, 99},
		{100000, 99, "fill", 200, 99},
		{100000, 99, "fit", 198, 99},
		{99, 100000, "", 99, 200},
		{99, 100000, "fill", 99, 200},
	} {
		t.Run(fmt.Sprintf("width=%d,height=%d,mode=%s", tc.width, tc.height, tc.mode), func(t *testing.T) {
			resized, w, h := Resized(".png", bytes.NewReader(src.Bytes()), tc.width, tc.height, tc.mode)
			config, err := png.DecodeConfig(resized)
			if err != nil {
				t.Fatalf("not an image: %v", err)
			}
			if config.Width != tc.wantWidth || config.Height != tc.wantHeight || w != config.Width || h != config.Height {
				t.Errorf("got a %dx%d image, reported as %dx%d, want %dx%d", config.Width, config.Height, w, h, tc.wantWidth, tc.wantHeight)
			}
		})
	}
}

// Filling a box from a narrow source crops before it scales, instead of first
// scaling the whole source to cover the box.
func TestResizedFillCropsFirst(t *testing.T) {
	var src bytes.Buffer
	if err := png.Encode(&src, image.NewNRGBA(image.Rect(0, 0, 10000, 10))); err != nil {
		t.Fatal(err)
	}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, w, h := Resized(".png", bytes.NewReader(src.Bytes()), 100, 100, "fill")
	runtime.ReadMemStats(&after)
	if w != 100 || h != 100 {
		t.Errorf("got %dx%d, want 100x100", w, h)
	}
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 16<<20 {
		t.Errorf("allocated %d bytes for a 100x100 fill of a 10000x10 source", allocated)
	}
}
