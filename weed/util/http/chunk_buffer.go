package http

import "math"

const (
	// MaxChunkBuffer is the largest chunk that is held in memory. Uploads count a
	// chunk's bytes in an int32, and so does a needle.
	MaxChunkBuffer = math.MaxInt32
	// ChunkBufferAhead is the most memory that the recorded size of a chunk gets
	// before any of its data has arrived.
	ChunkBufferAhead = 64 << 20
)

// ReadChunkInSteps reads the size bytes that an entry records for a chunk. The
// size can be wrong, so buffer, which the caller allocates for up to
// ChunkBufferAhead of them, is replaced by one of twice its size only once read
// has filled it. It returns the last buffer, on an error as well.
func ReadChunkInSteps(buffer []byte, size int, read func(part []byte, at int) error) ([]byte, error) {
	for filled := 0; ; {
		if err := read(buffer[filled:], filled); err != nil {
			return buffer, err
		}
		filled = len(buffer)
		if filled >= size {
			return buffer, nil
		}
		next := size
		if filled < size/2 {
			next = max(filled, 1) * 2
		}
		grown := make([]byte, next)
		copy(grown, buffer)
		buffer = grown
	}
}
