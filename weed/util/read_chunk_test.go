package util

import (
	"bytes"
	"errors"
	"io"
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
