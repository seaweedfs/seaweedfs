package util

import (
	"bytes"
	"io"
)

// minChunkRead is the first allocation ReadChunk makes for an empty buffer,
// as bytes.Buffer.ReadFrom does.
const minChunkRead = 512

// ReadChunk replaces buf's contents with the next size bytes of r, or with
// what is left when r ends first; the end of r is not an error. On an error
// buf holds the bytes read before it.
//
// buf grows as the data arrives, doubling, but never past size bytes.
// bytes.Buffer.ReadFrom over an io.LimitReader is not used for this: it wants
// free space before every read, including the one that finds the end, so a
// buffer it fills to exactly size bytes grows to twice size, and every full
// chunk costs twice the memory an upload limit counts for it.
func ReadChunk(buf *bytes.Buffer, r io.Reader, size int) (int64, error) {
	buf.Reset()
	data := buf.AvailableBuffer()
	var err error
	for len(data) < size && err == nil {
		if len(data) == cap(data) {
			grown := make([]byte, len(data), min(max(2*cap(data), minChunkRead), size))
			copy(grown, data)
			data = grown
		}
		var m int
		m, err = r.Read(data[len(data):min(cap(data), size)])
		data = data[:len(data)+m]
	}
	// data is buf's own storage or a larger slice that replaces it; either
	// way buf now holds exactly the bytes read, without copying them.
	*buf = *bytes.NewBuffer(data)
	if err == io.EOF {
		err = nil
	}
	return int64(len(data)), err
}
