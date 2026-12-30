package page_writer

type DirtyPages interface {
	AddPage(offset int64, data []byte, isSequential bool, tsNs int64) (n int, err error)
	FlushData() error
	// SealData starts the uploads FlushData waits for, and returns.
	SealData()
	HasWrites() bool
	HasPendingUploads() bool
	// HasLostUploads reports whether a failed upload dropped written data, which
	// is then neither pending nor in the file's chunks.
	HasLostUploads() bool
	// EachUnstored calls fn for every written range that may be in none of the
	// file's chunks: still pending, or dropped by a failed upload.
	EachUnstored(fn func(start, stop int64))
	// ReadDirtyDataAt fails, with an error that matches ErrDirtyDataUnreadable,
	// when the range holds written bytes that cannot be read back or that a
	// failed upload dropped.
	ReadDirtyDataAt(data []byte, startOffset int64, tsNs int64) (maxStop int64, err error)
	Destroy()
	LockForRead(startOffset, stopOffset int64)
	UnlockForRead(startOffset, stopOffset int64)
	EvictOneWritableChunk(inUse bool) bool
	ProactiveFlush(nowNs, idleThresholdNs, maxHoldNs, fillRatio int64, frontierLag int, isSequential bool) bool
}

func max(x, y int64) int64 {
	if x > y {
		return x
	}
	return y
}
func min(x, y int64) int64 {
	if x < y {
		return x
	}
	return y
}
