package util

import (
	"bytes"
	"io"
)

// minChunkRead is the first allocation ReadUpTo makes for an empty buffer,
// and the size of the read that looks for the end of r, as
// bytes.Buffer.ReadFrom uses.
const minChunkRead = 512

// ReadChunk replaces buf's contents with the next size bytes of r, or with
// what is left when r ends first; the end of r is not an error. On an error
// buf holds the bytes read before it. buf never grows past size bytes.
func ReadChunk(buf *bytes.Buffer, r io.Reader, size int) (int64, error) {
	return ReadUpTo(buf, r, size, 0)
}

// ReadUpTo replaces buf's contents with the bytes of r, at most limit of them:
// fewer when r ends first, which is not an error. On an error buf holds the
// bytes read before it. expect, when positive, is how long r is announced to
// be, such as a request's Content-Length.
//
// buf grows by doubling as the data arrives, but never past limit, and not
// past expect while the data is within it. A buffer the data fills exactly is
// not grown to look for the end of r: a small read past it does that, and
// only data found there grows the buffer.
//
// bytes.Buffer.ReadFrom is not used for this: it wants free space before every
// read, including the one that finds the end, so data that fills its buffer
// exactly makes it grow to twice that size, and every upload body or chunk
// held twice the memory an upload limit counts for it.
func ReadUpTo(buf *bytes.Buffer, r io.Reader, limit, expect int) (int64, error) {
	buf.Reset()
	data := buf.AvailableBuffer()
	var err error
	var probe []byte
	for len(data) < limit && err == nil {
		var m int
		if len(data) < cap(data) {
			m, err = r.Read(data[len(data):min(cap(data), limit)])
			data = data[:len(data)+m]
			continue
		}
		if cap(data) > 0 {
			if probe == nil {
				probe = make([]byte, minChunkRead)
			}
			m, err = r.Read(probe[:min(len(probe), limit-len(data))])
			if m == 0 {
				continue
			}
		}
		grownCap := doubledCap(cap(data), limit)
		if expect > len(data) {
			grownCap = min(grownCap, expect)
		}
		grownCap = min(max(grownCap, len(data)+m), limit)
		grown := make([]byte, len(data), grownCap)
		copy(grown, data)
		data = append(grown, probe[:m]...)
	}
	// data is buf's own storage or a larger slice that replaces it; either
	// way buf now holds exactly the bytes read, without copying them.
	*buf = *bytes.NewBuffer(data)
	if err == io.EOF {
		err = nil
	}
	return int64(len(data)), err
}

// doubledCap is twice capacity, at least minChunkRead, and at most limit,
// without overflowing int: a buffer past half of math.MaxInt, which a 32-bit
// build reaches at 1 GiB, would otherwise double to a negative size and grow
// by the few bytes of each read, copying everything read so far every time.
func doubledCap(capacity, limit int) int {
	if capacity >= limit-capacity {
		return limit
	}
	return max(2*capacity, minChunkRead)
}
