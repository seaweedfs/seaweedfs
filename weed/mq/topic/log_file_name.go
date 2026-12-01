package topic

import (
	"fmt"
	"time"
)

// LogFileName names a flushed window by its start second, then its first offset,
// so names sort by time and then by offset.
func LogFileName(startTime time.Time, minOffset int64) string {
	return fmt.Sprintf("%s.%020d", startTime.UTC().Format(TIME_FORMAT), max(minOffset, 0))
}
