package mempressure

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/seaweedfs/seaweedfs/weed/stats"
)

func writeCgroup(t *testing.T, max, current, stat string) string {
	t.Helper()
	dir := t.TempDir()
	for name, content := range map[string]string{"memory.max": max, "memory.current": current, "memory.stat": stat} {
		if content == "" {
			continue
		}
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

const gib = 1 << 30

func TestReadCgroup(t *testing.T) {
	tests := []struct {
		name     string
		max      string
		current  string
		stat     string
		wantUsed uint64
		wantErr  error
	}{
		{
			// A healthy volume server after a large read: the limit is full of
			// clean cache, and almost nothing is really in use.
			name: "clean inactive cache is not in use", max: "4294967296\n", current: "4290000000\n",
			stat:     "anon 226492416\nfile 4000000000\ninactive_file 3900000000\nactive_file 100000000\nfile_dirty 0\nfile_writeback 0\n",
			wantUsed: 4290000000 - 4000000000,
		},
		{
			// A volume server whose files are read again and again: the kernel
			// moved the cache to the active list, and it is as droppable there.
			name: "clean active cache is not in use", max: "4294967296\n", current: "4290000000\n",
			stat:     "anon 250000000\nfile 3940000000\ninactive_file 5000000\nactive_file 3935000000\nfile_dirty 0\nfile_writeback 0\n",
			wantUsed: 4290000000 - 3940000000,
		},
		{
			// tmpfs pages are in "file" but on neither file list: they stay.
			name: "tmpfs is in use", max: "4294967296\n", current: "3000000000\n",
			stat:     "anon 500000000\nfile 2400000000\nshmem 400000000\ninactive_file 1500000000\nactive_file 500000000\nfile_dirty 0\nfile_writeback 0\n",
			wantUsed: 3000000000 - 2000000000,
		},
		{
			// Pages waiting for a slow disk sit on the inactive list too, but
			// cannot be dropped: they count.
			name: "dirty and writeback pages are in use", max: "4294967296\n", current: "4000000000\n",
			stat:     "anon 1000000000\nfile 3000000000\ninactive_file 2500000000\nfile_dirty 900000000\nfile_writeback 400000000\n",
			wantUsed: 4000000000 - (2500000000 - 1300000000),
		},
		{
			name: "more dirty than inactive subtracts nothing", max: "4294967296\n", current: "2000000000\n",
			stat:     "inactive_file 100\nfile_dirty 500\nfile_writeback 0\n",
			wantUsed: 2000000000,
		},
		{name: "no limit", max: "max\n", current: "1\n", stat: "inactive_file 0\n", wantErr: ErrNoLimit},
		{name: "no cgroup files", wantErr: ErrNoLimit},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			u, err := ReadCgroup(writeCgroup(t, tt.max, tt.current, tt.stat))
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}
			if err == nil && (u.Used != tt.wantUsed || u.Limit != 4*gib) {
				t.Fatalf("usage = %+v, want used %d of %d", u, tt.wantUsed, uint64(4*gib))
			}
		})
	}
}

// Only an absent memory.max or the literal "max" is "no limit": a sampler
// that took a failed read for a removed limit would end the refusals.
func TestReadCgroupUnreadableLimitIsNotNoLimit(t *testing.T) {
	garbled := writeCgroup(t, "4294967296 junk\n", "1\n", "inactive_file 0\n")
	unreadable := writeCgroup(t, "", "1\n", "inactive_file 0\n")
	if err := os.Mkdir(filepath.Join(unreadable, "memory.max"), 0o755); err != nil {
		t.Fatal(err)
	}
	for name, dir := range map[string]string{"garbled": garbled, "unreadable": unreadable} {
		if _, err := ReadCgroup(dir); err == nil || errors.Is(err, ErrNoLimit) {
			t.Errorf("%s memory.max: err = %v, want a read error", name, err)
		}
	}
}

func TestNoLimitOnNamesTheCgroupAndTheParentCase(t *testing.T) {
	err := noLimitOn("/sys/fs/cgroup/system.slice/weed.service")
	want := "no cgroup v2 memory limit on this process's cgroup /sys/fs/cgroup/system.slice/weed.service (a limit set only on a parent cgroup is not followed)"
	if !errors.Is(err, ErrNoLimit) || err.Error() != want {
		t.Fatalf("noLimitOn = %q, want %q wrapping ErrNoLimit", err, want)
	}
}

func TestMonitorRefusesAtTheMarkAndAdmitsTenPointsLower(t *testing.T) {
	gauge := testutil.ToFloat64(stats.MemoryPressureRefusing)
	stats.MemoryPressureRefusing.Set(0)
	t.Cleanup(func() { stats.MemoryPressureRefusing.Set(gauge) })
	var used uint64
	var readErr error
	m, err := NewMonitor(80, func() (Usage, error) { return Usage{Used: used, Limit: 1000}, readErr })
	if err != nil {
		t.Fatal(err)
	}
	steps := []struct {
		used uint64
		err  error
		want bool
	}{
		{used: 799, want: false}, // just under the mark
		{used: 800, want: true},  // at the mark
		{used: 750, want: true},  // between the marks: still refusing
		{used: 700, want: true},  // at the lower mark: still refusing
		{used: 699, want: false}, // under it
		{used: 750, want: false}, // between the marks on the way up: still admitting
		{used: 900, want: true},
		{used: 0, err: errors.New("cgroup gone"), want: true}, // a failed reading changes nothing
		{used: 0, err: ErrNoLimit, want: false},               // the limit was removed: nothing to protect
		{used: 0, err: ErrNoLimit, want: false},
		{used: 900, want: true}, // a limit set again is followed again
	}
	for i, s := range steps {
		used, readErr = s.used, s.err
		m.Sample()
		if got := m.Refusing(); got != s.want {
			t.Fatalf("step %d (used %d): refusing = %v, want %v", i, s.used, got, s.want)
		}
		if gauge := testutil.ToFloat64(stats.MemoryPressureRefusing); (gauge == 1) != s.want {
			t.Fatalf("step %d (used %d): refusing gauge = %v, want %v", i, s.used, gauge, s.want)
		}
	}
}

// A reading at the mark is collected before it is judged, and a refusing
// server is collected again every reclaimEverySamples samples: garbage the
// runtime has not returned yet must neither start a refusal nor keep one.
func TestMonitorCollectsGarbageBeforeAndWhileRefusing(t *testing.T) {
	used, garbage, reclaims := uint64(0), uint64(0), 0
	m, err := NewMonitor(80, func() (Usage, error) { return Usage{Used: used + garbage, Limit: 1000}, nil })
	if err != nil {
		t.Fatal(err)
	}
	m.reclaim = func() { reclaims++; garbage = 0 }

	used, garbage = 300, 600 // at the mark, mostly garbage
	m.Sample()
	if m.Refusing() || reclaims != 1 {
		t.Fatalf("garbage alone: refusing = %v after %d collections, want admitting after 1", m.Refusing(), reclaims)
	}

	used, garbage = 850, 0 // really in use; the last collection was one sample ago
	m.Sample()
	if !m.Refusing() || reclaims != 1 {
		t.Fatalf("live memory at the mark: refusing = %v after %d collections, want refusing after 1", m.Refusing(), reclaims)
	}

	used, garbage = 300, 600 // the load is gone, what it left is garbage
	for i := 0; i < reclaimEverySamples-2; i++ {
		m.Sample()
	}
	if !m.Refusing() || reclaims != 1 {
		t.Fatalf("before the next collection is due: refusing = %v after %d collections", m.Refusing(), reclaims)
	}
	m.Sample()
	if m.Refusing() || reclaims != 2 {
		t.Fatalf("after the due collection: refusing = %v after %d collections, want admitting after 2", m.Refusing(), reclaims)
	}

	used, garbage = 300, 0 // healthy: never collected
	for i := 0; i < 3*reclaimEverySamples; i++ {
		m.Sample()
	}
	if reclaims != 2 {
		t.Fatalf("a healthy server was collected %d times", reclaims-2)
	}
}

// After a refusal requests come in a few at a time, twice as many at each
// sample, until all are admitted; reaching the mark again closes the door.
func TestMonitorAdmitsGraduallyAfterARefusal(t *testing.T) {
	var used uint64
	m, err := NewMonitor(80, func() (Usage, error) { return Usage{Used: used, Limit: 1000}, nil })
	if err != nil {
		t.Fatal(err)
	}
	admitted := func() (n int) {
		for n < 2*rampLast && m.Admit() {
			n++
		}
		return n
	}
	sample := func(u uint64) int { used = u; m.Sample(); return admitted() }

	if n := sample(500); n != 2*rampLast {
		t.Fatalf("a server that never refused admitted %d requests, want all", n)
	}
	for round := range 2 {
		if n := sample(850); n != 0 {
			t.Fatalf("round %d: %d requests admitted at the mark", round, n)
		}
		if n := sample(750); n != 0 {
			t.Fatalf("round %d: %d requests admitted between the marks while refusing", round, n)
		}
		if n := sample(690); n != rampFirst {
			t.Fatalf("round %d: %d requests admitted first, want %d", round, n, rampFirst)
		}
		if m.Refusing() {
			t.Fatalf("round %d: the ramp counts as refusing", round)
		}
		if n := sample(750); n != 2*rampFirst { // between the marks on the way up
			t.Fatalf("round %d: %d requests admitted next, want %d", round, n, 2*rampFirst)
		}
	}
	for want := 4 * rampFirst; want <= rampLast; want *= 2 {
		if n := sample(500); n != want {
			t.Fatalf("%d requests admitted, want %d", n, want)
		}
	}
	if n := sample(500); n != 2*rampLast {
		t.Fatalf("%d requests admitted after the ramp, want all", n)
	}
}

// Readings that fail once refusals have ended must not leave requests held to
// the ramp's last step: the ramp goes on. While refusing they change nothing.
func TestMonitorRampGoesOnWhenReadingsFail(t *testing.T) {
	var used uint64
	var readErr error
	m, err := NewMonitor(80, func() (Usage, error) { return Usage{Used: used, Limit: 1000}, readErr })
	if err != nil {
		t.Fatal(err)
	}
	failed := errors.New("too many open files")
	used = 850
	m.Sample()
	readErr = failed
	m.Sample()
	if !m.Refusing() || m.Admit() {
		t.Fatal("a failed reading ended the refusal")
	}
	used, readErr = 690, nil
	m.Sample()
	readErr = failed
	admitted := func() (n int) {
		m.Sample()
		for n < 2*rampLast && m.Admit() {
			n++
		}
		return n
	}
	for want := 2 * rampFirst; want <= rampLast; want *= 2 {
		if n := admitted(); n != want {
			t.Fatalf("%d requests admitted, want %d", n, want)
		}
	}
	if n := admitted(); n != 2*rampLast {
		t.Fatalf("%d requests admitted after the ramp, want all", n)
	}
}

// The sample that starts a refusal must not let more in first, least of all
// everything at the last step.
func TestMonitorDoesNotAdvanceTheRampAtTheMark(t *testing.T) {
	var used uint64
	m, err := NewMonitor(80, func() (Usage, error) { return Usage{Used: used, Limit: 1000}, nil })
	if err != nil {
		t.Fatal(err)
	}
	for _, used = range []uint64{850, 690} {
		m.Sample()
	}
	for m.rampSize < rampLast {
		m.Sample()
	}
	m.rampLeft.Store(0)
	used = 850
	m.Sample()
	if !m.ramping.Load() || m.rampLeft.Load() != 0 {
		t.Fatalf("the sample at the mark moved the ramp on: ramping = %v, %d left", m.ramping.Load(), m.rampLeft.Load())
	}
}

func TestMonitorRejectsMarksItCannotHonour(t *testing.T) {
	for _, percent := range []int{-1, 5, 10, 101} {
		if _, err := NewMonitor(percent, nil); err == nil {
			t.Errorf("NewMonitor(%d) accepted", percent)
		}
	}
}

func TestNilMonitorAndUnstartedProcessNeverRefuse(t *testing.T) {
	var m *Monitor
	if !m.Admit() || !Admit() {
		t.Fatal("not admitting without a monitor")
	}
	if m.Refusing() || Refusing() || Enabled() {
		t.Fatal("refusing without a monitor")
	}
	Start(0) // off
	if Refusing() {
		t.Fatal("Start(0) turned refusing on")
	}
}
