package volume

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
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

// On a host that was never suspended the two clocks read the same, so a guard
// on the wrong one would pass. In a time namespace only CLOCK_BOOTTIME is moved
// ahead, as a suspend does, and the real hostBootTime is read there.
func TestHostBootTimeReadsTheClockThatASuspendMoves(t *testing.T) {
	const child, offset = "SW_BLOCK_TEST_BOOT_OFFSET_CHILD", 100000 * time.Second
	if os.Getenv(child) != "" {
		var mono unix.Timespec
		if err := unix.ClockGettime(unix.CLOCK_MONOTONIC, &mono); err != nil {
			t.Fatal(err)
		}
		boot, err := hostBootTime()
		if err != nil {
			t.Fatal(err)
		}
		fmt.Printf("ahead=%d\n", int64(boot)-mono.Nano())
		return
	}
	if hostBootClock != unix.CLOCK_BOOTTIME {
		t.Errorf("the guard reads clock %d, want CLOCK_BOOTTIME (%d)", hostBootClock, unix.CLOCK_BOOTTIME)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	namespace := []string{"--user", "--map-root-user", "--time", "--boottime", fmt.Sprint(int64(offset / time.Second)), "--fork"}
	if out, err := exec.CommandContext(ctx, "unshare", append(namespace, "true")...).CombinedOutput(); err != nil {
		t.Skipf("no time namespace here (%v: %s); only the clock's name was checked", err, strings.TrimSpace(string(out)))
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, "unshare", append(namespace, exe, "-test.run=^"+t.Name()+"$")...)
	cmd.Env = append(os.Environ(), child+"=1")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("read the clock in the namespace: %v\n%s", err, out)
	}
	_, rest, found := strings.Cut(string(out), "ahead=")
	var ahead int64
	if _, err := fmt.Sscan(rest, &ahead); !found || err != nil {
		t.Fatalf("no reading from the namespace (%v):\n%s", err, out)
	}
	if time.Duration(ahead) < offset-time.Second {
		t.Errorf("with the boot clock %s ahead, hostBootTime is %s ahead of the monotonic clock", offset, time.Duration(ahead))
	}
}
