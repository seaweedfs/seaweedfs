package volume

import (
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// hostBootTime reads the clock that counts suspended time: it is never behind
// CLOCK_MONOTONIC, and it advances.
func TestHostBootTimeIsTheSuspendAwareClock(t *testing.T) {
	var mono unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_MONOTONIC, &mono); err != nil {
		t.Fatal(err)
	}
	read := func() time.Duration {
		t.Helper()
		d, err := hostBootTime()
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	boot := read()
	if boot < time.Duration(mono.Nano()) {
		t.Fatalf("boot time %s is behind the monotonic clock %s", boot, time.Duration(mono.Nano()))
	}
	for deadline := time.Now().Add(time.Second); read() == boot; {
		if time.Now().After(deadline) {
			t.Fatal("the boot clock does not advance")
		}
	}
	t.Logf("suspended so far on this host: %s", (boot - time.Duration(mono.Nano())).Round(time.Millisecond))
}
