package volume

import (
	"time"

	"golang.org/x/sys/unix"
)

// hostBootClock counts suspended time; CLOCK_MONOTONIC does not.
const hostBootClock = unix.CLOCK_BOOTTIME

// hostBootTime is the time since the host booted, suspended time included.
// Go's monotonic reading is CLOCK_MONOTONIC, which stops during a suspend.
func hostBootTime() (time.Duration, error) {
	var ts unix.Timespec
	if err := unix.ClockGettime(hostBootClock, &ts); err != nil {
		return 0, err
	}
	return time.Duration(ts.Nano()), nil
}
