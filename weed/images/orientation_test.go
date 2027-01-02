package images

import (
	"bytes"
	"image"
	"image/color"
	"image/draw"
	"image/jpeg"
	"os"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestXYZ(t *testing.T) {
	fname := "sample1.jpg"

	dat, _ := os.ReadFile(fname)

	fixed_data, err := FixJpgOrientation(t.Context(), dat)
	if err != nil {
		t.Fatal(err)
	}

	util.WriteFile("fixed1.jpg", fixed_data, 0644)

	os.Remove("fixed1.jpg")

}

// jpegWithOrientation encodes im with an EXIF segment that holds only the orientation tag.
func jpegWithOrientation(t *testing.T, im image.Image, orientation byte) []byte {
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, im, nil); err != nil {
		t.Fatal(err)
	}
	data := buf.Bytes()
	exif := []byte("\xff\xe1\x00\x22Exif\x00\x00MM\x00\x2a\x00\x00\x00\x08\x00\x01\x01\x12\x00\x03\x00\x00\x00\x01\x00")
	exif = append(exif, orientation, 0, 0, 0, 0, 0, 0)
	return bytes.Join([][]byte{data[:2], exif, data[2:]}, nil)
}

func TestFixJpgOrientationKeepsEveryPixel(t *testing.T) {
	gray := color.NRGBA{R: 200, G: 200, B: 200, A: 255}
	for orientation := byte(2); orientation <= 8; orientation++ {
		for _, size := range []image.Point{{X: 33, Y: 16}, {X: 16, Y: 33}} {
			src := image.NewNRGBA(image.Rectangle{Max: size})
			draw.Draw(src, src.Bounds(), image.NewUniform(gray), image.Point{}, draw.Src)

			oriented, err := FixJpgOrientation(t.Context(), jpegWithOrientation(t, src, orientation))
			if err != nil {
				t.Fatal(err)
			}
			fixed, err := jpeg.Decode(bytes.NewReader(oriented))
			if err != nil {
				t.Fatal(err)
			}
			want := size
			if orientation >= 5 {
				want = image.Pt(size.Y, size.X)
			}
			if got := fixed.Bounds().Size(); got != want {
				t.Errorf("orientation %d of %v: size %v, want %v", orientation, size, got, want)
			}
			for y := 0; y < fixed.Bounds().Dy(); y++ {
				for x := 0; x < fixed.Bounds().Dx(); x++ {
					if r, _, _, _ := fixed.At(x, y).RGBA(); r>>8 < 190 {
						t.Fatalf("orientation %d of %v: pixel %d,%d has red %d, want about 200", orientation, size, x, y, r>>8)
					}
				}
			}
		}
	}
}

func TestReadOrientation(t *testing.T) {
	const soi, exif, bigEndian = "\xff\xd8", "\xff\xe1\x00\x22Exif\x00\x00", "MM\x00*\x00\x00\x00\x08\x00\x01"
	const pad = "\x00\x00\x00\x00"
	const six = exif + bigEndian + "\x01\x12\x00\x03\x00\x00\x00\x01\x00\x06\x00\x00" + pad
	for name, tc := range map[string]struct {
		data string
		want int
	}{
		"big endian":        {soi + six, 6},
		"little endian":     {soi + exif + "II*\x00\x08\x00\x00\x00\x01\x00\x12\x01\x03\x00\x01\x00\x00\x00\x08\x00\x00\x00" + pad, 8},
		"stored as long":    {soi + exif + bigEndian + "\x01\x12\x00\x04\x00\x00\x00\x01\x00\x00\x00\x03" + pad, 3},
		"after others":      {soi + "\xff\xe0\x00\x04\x00\x00\xff\xe1\x00\x05xmp\xff" + six, 6},
		"after the pixels":  {soi + "\xff\xda\x00\x02" + six, 0},
		"not a jpeg":        {"\x89PNG" + six, 0},
		"bare exif":         {bigEndian + "\x01\x12\x00\x03\x00\x00\x00\x01\x00\x06\x00\x00" + pad, 0},
		"truncated":         {soi + six[:20], 0},
		"short segment":     {soi + "\xff\xe1\x00\x00", 0},
		"offset beyond":     {soi + exif + "MM\x00*\xff\xff\xff\xff\x00\x01" + pad + pad + pad + pad, 0},
		"another tag count": {soi + exif + bigEndian + "\x01\x1a\x00\x05\xe0\x00\x00\x01\x00\x00\x00\x00" + pad, 0},
		"no value":          {soi + exif + bigEndian + "\x01\x12\x00\x03\x00\x00\x00\x00\x00\x06\x00\x00" + pad, 0},
		"values elsewhere":  {soi + exif + bigEndian + "\x01\x12\x00\x03\x00\x00\x00\x03\x00\x06\x00\x00" + pad, 0},
	} {
		if got := readOrientation([]byte(tc.data)); got != tc.want {
			t.Errorf("%s: orientation %d, want %d", name, got, tc.want)
		}
	}
}
