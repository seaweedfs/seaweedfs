package volume

import (
	"time"

	"golang.org/x/sys/unix"
)

// hostBootTime is the time since the host booted, suspended time included.
// Go's monotonic reading is CLOCK_MONOTONIC, which stops during a suspend.
func hostBootTime() (time.Duration, error) {
	var ts unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_BOOTTIME, &ts); err != nil {
		return 0, err
	}
	return time.Duration(ts.Nano()), nil
}
