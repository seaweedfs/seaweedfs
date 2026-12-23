package page_writer

type DirtyPages interface {
	AddPage(offset int64, data []byte, isSequential bool, tsNs int64) (n int, err error)
	FlushData() error
	HasWrites() bool
	HasPendingUploads() bool
	// HasLostUploads reports whether a failed upload dropped written data, which
	// is then neither pending nor in the file's chunks.
	HasLostUploads() bool
	// ReadDirtyDataAt fails, with an error that matches ErrDirtyDataUnreadable,
	// when the range holds written bytes that cannot be read back or that a
	// failed upload dropped.
	ReadDirtyDataAt(data []byte, startOffset int64, tsNs int64) (maxStop int64, err error)
	Destroy()
	LockForRead(startOffset, stopOffset int64)
	UnlockForRead(startOffset, stopOffset int64)
	EvictOneWritableChunk() bool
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
