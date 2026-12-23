package util

import (
	"bytes"
	"io"
	"math"
)

// minChunkRead is the first allocation ReadUpTo makes for an empty buffer,
// and the size of the read that looks for the end of r, as
// bytes.Buffer.ReadFrom uses.
const minChunkRead = 512

// ReadChunk replaces buf's contents with the next size bytes of r, or with
// what is left when r ends first; the end of r is not an error. On an error
// buf holds the bytes read before it, as ReadUpTo says. buf never holds more
// than size bytes: a larger buffer, such as one a pool kept from an upload
// with a bigger chunk size, gives up its storage first, or a small chunk
// would hold all of it while charged for its own size.
func ReadChunk(buf *bytes.Buffer, r io.Reader, size int) (int64, error) {
	if buf.Cap() > size {
		*buf = bytes.Buffer{}
	}
	return ReadUpTo(buf, r, size, 0)
}

// ReadUpTo replaces buf's contents with the bytes of r, at most limit of them:
// fewer when r ends first, which is not an error. On an error buf holds the
// bytes read before it, except with bytes.ErrTooLarge: then it holds the bytes
// that fit before the buffer could not grow, and up to minChunkRead bytes read
// past them are dropped. expect, when positive, is how long r is announced to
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
		grownCap, tooLarge := doubledCap(cap(data))
		if tooLarge != nil {
			err = tooLarge
			break
		}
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

// doubledCap is twice capacity, at least minChunkRead. Like bytes.Buffer, it
// refuses with bytes.ErrTooLarge a buffer that cannot double within an int,
// which a 32-bit build reaches at 1 GiB: the read then fails with that error
// instead of allocating a replacement that may not fit beside the buffer.
func doubledCap(capacity int) (int, error) {
	if capacity > math.MaxInt/2 {
		return 0, bytes.ErrTooLarge
	}
	return max(2*capacity, minChunkRead), nil
}
