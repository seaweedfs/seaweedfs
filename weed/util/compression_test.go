package util

import (
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"testing"
)

func jsonLines(size int) []byte {
	r := rand.New(rand.NewSource(1))
	var b bytes.Buffer
	for b.Len() < size {
		fmt.Fprintf(&b, `{"id":%d,"user":"user-%d","state":"active","score":%f}`+"\n", r.Int63(), r.Intn(5000), r.Float64())
	}
	return b.Bytes()[:size]
}

// Volumes hold needles that the standard library compressed.
func TestGzipAgreesWithStandardLibrary(t *testing.T) {
	random := make([]byte, 300<<10)
	rand.New(rand.NewSource(1)).Read(random)
	for name, plain := range map[string][]byte{
		"empty": {}, "one byte": {7}, "zeros": make([]byte, 1<<20), "random": random, "json": jsonLines(1 << 20),
	} {
		t.Run(name, func(t *testing.T) {
			compressed, err := GzipData(plain)
			if err != nil {
				t.Fatal(err)
			}
			zr, err := gzip.NewReader(bytes.NewReader(compressed))
			if err != nil {
				t.Fatal(err)
			}
			if got, err := io.ReadAll(zr); err != nil || !bytes.Equal(got, plain) {
				t.Errorf("standard library read %d of %d bytes: %v", len(got), len(plain), err)
			}

			var members bytes.Buffer
			for level := gzip.HuffmanOnly; level <= gzip.BestCompression; level++ {
				zw, err := gzip.NewWriterLevel(&members, level)
				if err != nil {
					t.Fatal(err)
				}
				zw.Write(plain)
				zw.Close()
			}
			want := bytes.Repeat(plain, gzip.BestCompression-gzip.HuffmanOnly+1)
			if got, err := DecompressData(members.Bytes()); err != nil || !bytes.Equal(got, want) {
				t.Errorf("read %d of %d bytes: %v", len(got), len(want), err)
			}
		})
	}
}

func TestDecompressDamagedData(t *testing.T) {
	compressed, err := GzipData(jsonLines(100 << 10))
	if err != nil {
		t.Fatal(err)
	}
	trailer := len(compressed) - 8 // checksum and size
	flipped := func(i int) []byte {
		data := bytes.Clone(compressed)
		data[i] ^= 1
		return data
	}
	for name, data := range map[string][]byte{
		"half":           compressed[:len(compressed)/2],
		"no trailer":     compressed[:trailer],
		"wrong checksum": flipped(trailer),
		"wrong size":     flipped(trailer + 4),
		"trailing bytes": append(bytes.Clone(compressed), "more"...),
	} {
		if _, err := DecompressData(data); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}

func TestDecompressIsLimited(t *testing.T) {
	plain := jsonLines(100 << 10)
	compressed, err := GzipData(plain)
	if err != nil {
		t.Fatal(err)
	}
	size := int64(len(plain))
	for _, sizeLimit := range []int64{size, math.MaxInt64} {
		if got, err := ungzipData(compressed, sizeLimit); err != nil || !bytes.Equal(got, plain) {
			t.Errorf("limit %d: read %d of %d bytes: %v", sizeLimit, len(got), size, err)
		}
	}
	for _, sizeLimit := range []int64{0, 1000, size - 1} {
		if got, err := ungzipData(compressed, sizeLimit); !errors.Is(err, ErrOverSizeLimit) || got != nil {
			t.Errorf("limit %d: read %d bytes: %v", sizeLimit, len(got), err)
		}
	}
}

func BenchmarkGzipData(b *testing.B) {
	for _, size := range []int{4 << 10, 64 << 10, 4 << 20} {
		plain := jsonLines(size)
		b.Run(BytesToHumanReadable(uint64(size)), func(b *testing.B) {
			b.SetBytes(int64(size))
			b.ReportAllocs()
			for b.Loop() {
				if _, err := GzipData(plain); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkDecompressData(b *testing.B) {
	for _, size := range []int{4 << 10, 64 << 10, 4 << 20} {
		compressed, err := GzipData(jsonLines(size))
		if err != nil {
			b.Fatal(err)
		}
		b.Run(BytesToHumanReadable(uint64(size)), func(b *testing.B) {
			b.SetBytes(int64(size))
			b.ReportAllocs()
			for b.Loop() {
				if _, err := DecompressData(compressed); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestIsCompressableFileType(t *testing.T) {
	tests := []struct {
		ext, mtype       string
		compress, isSure bool
	}{
		{".json", "", true, true},
		{".JSON", "", true, true},
		{"", "application/json", true, true},
		{"", "application/json; charset=utf-8", true, true},
		{"", "application/ld+json", true, true},
		{"", "application/x-ndjson", true, true},
		{"", "application/json-seq", true, true},
		{"", "Application/JSON", true, true},
		{"", "text/plain; charset=utf-8", true, true},
		{"", "application/xml", true, true},
		{".gz", "application/json", false, true},
		{"", "application/gzip", false, false},
		{"", "image/png", false, true},
		{"", "", false, false},
	}
	for _, tt := range tests {
		compress, isSure := IsCompressableFileType(tt.ext, tt.mtype)
		if compress != tt.compress || isSure != tt.isSure {
			t.Errorf("IsCompressableFileType(%q, %q) = (%v, %v), want (%v, %v)", tt.ext, tt.mtype, compress, isSure, tt.compress, tt.isSure)
		}
	}
}
