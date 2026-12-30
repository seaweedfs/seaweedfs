package page_writer

import (
	"errors"
	"io"
)

// ErrDirtyDataUnreadable marks a read that overlaps dirty data which cannot be
// read back from where it is buffered.
var ErrDirtyDataUnreadable = errors.New("dirty data cannot be read back")

type SaveToStorageFunc func(reader io.Reader, offset int64, size int64, modifiedTsNs int64, cleanupFn func())

type PageChunk interface {
	FreeResource()
	WriteDataAt(src []byte, offset int64, tsNs int64) (n int)
	// ReadDataAt copies the written bytes that overlap [off, off+len(p)) into p
	// and returns the furthest offset it filled. It fails, with an error that
	// matches ErrDirtyDataUnreadable, when written bytes in that range cannot
	// be read back: serving the range from elsewhere would return other data.
	ReadDataAt(p []byte, off int64, tsNs int64) (maxStop int64, err error)
	IsComplete() bool
	IsContiguouslyWritten() bool
	ActivityScore() int64
	WrittenSize() int64
	LastWriteTsNs() int64
	// LastUsedTsNs is when the chunk was last written or read. LastWriteTsNs is
	// when the write came, which may have waited for the chunk since.
	LastUsedTsNs() int64
	SaveContent(saveFn SaveToStorageFunc)
	// writtenRanges returns the file ranges written to the chunk.
	writtenRanges() []fileRange
}
