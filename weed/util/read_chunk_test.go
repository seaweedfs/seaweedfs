package util

import (
	"bytes"
	"errors"
	"io"
	"math"
	"testing"
	"testing/iotest"
)

func TestReadChunkSplitsAStreamIntoChunks(t *testing.T) {
	stream := bytes.Repeat([]byte("0123456789"), 25) // 250 bytes
	// One byte per Read, the way a slow body arrives.
	r := iotest.OneByteReader(bytes.NewReader(stream))
	var buf bytes.Buffer
	var got []byte
	var sizes []int64
	for {
		n, err := ReadChunk(&buf, r, 100)
		if err != nil {
			t.Fatalf("ReadChunk: %v", err)
		}
		if n != int64(buf.Len()) {
			t.Fatalf("returned %d, buffer holds %d", n, buf.Len())
		}
		if n == 0 {
			break
		}
		sizes = append(sizes, n)
		got = append(got, buf.Bytes()...)
	}
	if !bytes.Equal(got, stream) {
		t.Fatalf("chunks do not reassemble the stream")
	}
	if want := []int64{100, 100, 50}; len(sizes) != len(want) || sizes[0] != want[0] || sizes[1] != want[1] || sizes[2] != want[2] {
		t.Fatalf("chunk sizes %v, want %v", sizes, want)
	}
}

// A full chunk must fit in a buffer of the chunk's size: bytes.Buffer.ReadFrom
// grew it to twice that while it read the end of the stream.
func TestReadChunkDoesNotGrowAFullBuffer(t *testing.T) {
	const size = 1 << 20
	var buf bytes.Buffer
	if _, err := ReadChunk(&buf, io.LimitReader(zeroReader{}, size), size); err != nil {
		t.Fatalf("ReadChunk: %v", err)
	}
	if buf.Len() != size || buf.Cap() != size {
		t.Fatalf("len %d cap %d after reading a full %d byte chunk", buf.Len(), buf.Cap(), size)
	}
	capBefore := buf.Cap()
	if _, err := ReadChunk(&buf, io.LimitReader(zeroReader{}, 2*size), size); err != nil {
		t.Fatalf("ReadChunk: %v", err)
	}
	if buf.Cap() != capBefore {
		t.Fatalf("reused buffer reallocated: cap %d, was %d", buf.Cap(), capBefore)
	}
}

// A small body must not cost a whole chunk: the last chunk of an object, or
// an object smaller than one chunk, is read into a buffer of about its size.
func TestReadChunkSizesTheBufferToTheData(t *testing.T) {
	var buf bytes.Buffer
	if _, err := ReadChunk(&buf, bytes.NewReader(make([]byte, 3000)), 8<<20); err != nil {
		t.Fatalf("ReadChunk: %v", err)
	}
	if buf.Len() != 3000 || buf.Cap() > 2*3000 {
		t.Fatalf("len %d cap %d for a 3000 byte body", buf.Len(), buf.Cap())
	}
	// A chunk size that is not a power of two still caps the buffer.
	if _, err := ReadChunk(&buf, io.LimitReader(zeroReader{}, 10<<20), 5<<20+1); err != nil {
		t.Fatalf("ReadChunk: %v", err)
	}
	if buf.Len() != 5<<20+1 || buf.Cap() != 5<<20+1 {
		t.Fatalf("len %d cap %d for a %d byte chunk", buf.Len(), buf.Cap(), 5<<20+1)
	}
}

func TestReadChunkKeepsWhatWasReadBeforeAnError(t *testing.T) {
	cut := errors.New("connection reset")
	r := io.MultiReader(bytes.NewReader([]byte("abcdef")), iotest.ErrReader(cut))
	var buf bytes.Buffer
	n, err := ReadChunk(&buf, r, 100)
	if !errors.Is(err, cut) {
		t.Fatalf("err = %v, want the reader's error", err)
	}
	if n != 6 || buf.String() != "abcdef" {
		t.Fatalf("read %d bytes %q, want the 6 before the error", n, buf.String())
	}
	if _, err := ReadChunk(&buf, iotest.ErrReader(io.ErrUnexpectedEOF), 100); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("a truncated body must stay an error, got %v", err)
	}
}

type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

func TestReadUpToFollowsTheAnnouncedLength(t *testing.T) {
	const limit = 64 << 20
	for _, tc := range []struct {
		name    string
		body    int
		expect  int
		wantCap int
	}{
		// The body is as long as announced: one buffer of that size.
		{"as announced", 3<<20 + 17, 3<<20 + 17, 3<<20 + 17},
		// Announced a little longer, as a multipart part inside its request.
		{"part of the announced length", 3 << 20, 3<<20 + 200, 3<<20 + 200},
		// Announced too short: the rest is still read, the buffer doubling.
		{"longer than announced", 3 << 20, 1 << 20, 4 << 20},
		// No length announced: doubling, but a body filling the buffer
		// exactly does not grow it.
		{"no announced length", 4 << 20, 0, 4 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			n, err := ReadUpTo(&buf, iotest.HalfReader(io.LimitReader(zeroReader{}, int64(tc.body))), limit, tc.expect)
			if err != nil || n != int64(tc.body) || buf.Len() != tc.body {
				t.Fatalf("read %d (buffer %d), err %v, want %d", n, buf.Len(), err, tc.body)
			}
			if buf.Cap() != tc.wantCap {
				t.Fatalf("cap %d, want %d", buf.Cap(), tc.wantCap)
			}
		})
	}
}

// A body over the limit is cut at limit bytes, so a caller reading limit+1
// sees that it was too large.
func TestReadUpToStopsAtTheLimit(t *testing.T) {
	var buf bytes.Buffer
	n, err := ReadUpTo(&buf, io.LimitReader(zeroReader{}, 10000), 1025, 10000)
	if err != nil || n != 1025 || buf.Cap() != 1025 {
		t.Fatalf("read %d cap %d err %v, want 1025 bytes in a 1025 byte buffer", n, buf.Cap(), err)
	}
}

// A buffer past half of math.MaxInt, as a 32-bit build has at 1 GiB, is not
// doubled: like bytes.Buffer, the read fails with bytes.ErrTooLarge.
func TestDoubledCapRefusesABufferThatCannotDouble(t *testing.T) {
	for _, tc := range []struct {
		name     string
		capacity int
		want     int
		wantErr  error
	}{
		{"empty", 0, minChunkRead, nil},
		{"doubles", 4 << 10, 8 << 10, nil},
		{"half of MaxInt", math.MaxInt / 2, math.MaxInt - 1, nil},
		{"past half of MaxInt", math.MaxInt/2 + 1, 0, bytes.ErrTooLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := doubledCap(tc.capacity)
			if got != tc.want || err != tc.wantErr {
				t.Fatalf("doubledCap(%d) = %d, %v, want %d, %v", tc.capacity, got, err, tc.want, tc.wantErr)
			}
		})
	}
}

func TestReadChunkDoesNotKeepALargerBuffer(t *testing.T) {
	// A pooled buffer that held a 1 MiB chunk is used for a 4 KiB one.
	buf := bytes.NewBuffer(make([]byte, 0, 1<<20))
	n, err := ReadChunk(buf, bytes.NewReader(bytes.Repeat([]byte("x"), 100)), 4096)
	if err != nil || n != 100 {
		t.Fatalf("ReadChunk = %d, %v; want 100, nil", n, err)
	}
	if buf.Cap() > 4096 {
		t.Fatalf("buffer kept %d bytes for a 4096-byte chunk", buf.Cap())
	}
}

func TestReadChunkReusesABufferWithinTheChunkSize(t *testing.T) {
	storage := make([]byte, 0, 1000)
	buf := bytes.NewBuffer(storage)
	n, err := ReadChunk(buf, bytes.NewReader(bytes.Repeat([]byte("x"), 100)), 4096)
	if err != nil || n != 100 {
		t.Fatalf("ReadChunk = %d, %v; want 100, nil", n, err)
	}
	if &buf.Bytes()[0] != &storage[:1][0] {
		t.Fatal("a buffer within the chunk size was replaced instead of reused")
	}
}
