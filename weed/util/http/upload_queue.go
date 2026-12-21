package http

import (
	"strconv"
	"time"
)

// UploadQueueExcessHeader is set by a volume server on its answer to a
// primary's replica forward when the uploads it holds as it answers take
// longer than its -uploadQueueTime: the value is that excess in seconds. The
// primary refuses client writes for volumes replicated to that server until
// the excess has passed since the answer came, instead of forwarding more
// than the replica finishes in time.
const UploadQueueExcessHeader = "X-Seaweed-Upload-Queue-Excess"

// FormatUploadQueueExcess writes d as seconds with millisecond precision.
func FormatUploadQueueExcess(d time.Duration) string {
	return strconv.FormatFloat(d.Seconds(), 'f', 3, 64)
}

// ParseUploadQueueExcess reads a header value written by
// FormatUploadQueueExcess; a missing, malformed or non-positive value is none,
// and a value above uploadQueueExcessMax counts as that much.
func ParseUploadQueueExcess(v string) time.Duration {
	if v == "" {
		return 0
	}
	seconds, err := strconv.ParseFloat(v, 64)
	if err != nil || !(seconds > 0) {
		return 0
	}
	if seconds >= uploadQueueExcessMax.Seconds() {
		return uploadQueueExcessMax
	}
	return time.Duration(seconds * float64(time.Second))
}

// uploadQueueExcessMax bounds how long one answer stops a primary's writes:
// after it, the next forward measures the replica again.
const uploadQueueExcessMax = 2 * time.Minute
