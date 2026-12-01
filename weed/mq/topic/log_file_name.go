package topic

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// LogFileName names a flushed window by its start second, then its first offset,
// so names sort by time and then by offset.
func LogFileName(startTime time.Time, minOffset int64) string {
	return fmt.Sprintf("%s.%020d", startTime.UTC().Format(TIME_FORMAT), max(minOffset, 0))
}

// LogFileTimePrefix is the start-second part of a log file name, which may carry an offset suffix.
func LogFileTimePrefix(name string) string {
	return name[:min(len(name), len(TIME_FORMAT))]
}

// ParseLogFileTime reads the start second of a log file named with or without an offset suffix.
func ParseLogFileTime(name string) (time.Time, error) {
	prefix := LogFileTimePrefix(name)
	if suffix := name[len(prefix):]; suffix != "" {
		digits, dotted := strings.CutPrefix(suffix, ".")
		if _, err := strconv.ParseUint(digits, 10, 64); !dotted || err != nil {
			return time.Time{}, fmt.Errorf("not a log file name: %q", name)
		}
	}
	return time.Parse(TIME_FORMAT, prefix)
}
