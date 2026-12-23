// Package mempressure lets a server refuse new data-carrying requests while
// the container it runs in is close to its memory limit, instead of being
// OOM-killed by the kernel.
//
// The request budgets (-concurrentUploadLimitMB and friends) count request
// bodies. They do not see what else a busy server holds: buffers pooled per
// request, goroutine stacks, socket buffers, and file pages written but not
// yet on disk. On a slow disk that last part alone can fill a container. The
// kernel accounts all of it to the cgroup, so this package samples the cgroup
// and turns "nearly full" into answers a client can retry.
//
// It is off unless Start is called with a percentage, and it stays off where
// there is no cgroup v2 memory limit to measure against.
package mempressure

import (
	"bufio"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/stats"
)

// RetryAfterSeconds is what a refused client is told to wait. Memory held by
// pages waiting for a disk drains over seconds, not milliseconds.
const RetryAfterSeconds = "2"

// hysteresisPercent is how far below the refuse mark usage must fall before
// requests are admitted again, so a server at the mark does not alternate
// between admitting and refusing on every sample.
const hysteresisPercent = 10

// sampleInterval bounds how long requests are admitted on an old reading. When
// refusals end, everything that waited comes in at once, and a busy server can
// take in hundreds of MiB in half a second.
const sampleInterval = 100 * time.Millisecond

// reclaimEverySamples spaces the forced garbage collections: at most one per
// this many samples (2 s) while usage is at the refuse mark or refusals are on.
const reclaimEverySamples = 20

// When refusals end, everything that waited or was told to retry comes back at
// once, and a busy server takes in more than the hysteresis leaves before the
// next reading. So requests are let in gradually: rampFirst of them until the
// next sample, then twice as many at each sample, and all of them once that
// passes rampLast (about a second). Reaching the mark again ends the ramp.
const (
	rampFirst = 4
	rampLast  = 1024
)

// ErrNoLimit means there is nothing to measure against: no cgroup v2, or a
// cgroup without a memory limit.
var ErrNoLimit = errors.New("no cgroup v2 memory limit")

// Usage is one reading of the container's memory.
type Usage struct {
	// Used is what the kernel cannot give back at once: everything charged to
	// the cgroup except clean file cache, which reclaim drops without I/O.
	// That covers the active list as well as the inactive one: a server whose
	// files are being read keeps them in active cache up to its limit, and
	// counting that would refuse requests on a healthy server for as long as
	// it is read. File pages that are dirty or under writeback are counted:
	// they stay until the disk has taken them.
	Used  uint64
	Limit uint64
}

// Monitor decides from periodic readings whether to refuse.
type Monitor struct {
	refuseAt uint64 // percent of the limit
	admitAt  uint64
	read     func() (Usage, error)
	refusing atomic.Bool

	// ramping is set from the end of a refusal until every request is admitted
	// again; meanwhile rampLeft is how many more are until the next sample.
	// rampSize is used only by Sample.
	ramping  atomic.Bool
	rampLeft atomic.Int64
	rampSize int64

	// reclaim returns memory the process no longer needs to the kernel. The Go
	// runtime lets the heap grow to GOMEMLIMIT before it collects, and gives
	// freed memory back slowly, so a reading at the mark may be mostly garbage,
	// and a server that has just shed its load would allocate too little to
	// trigger the collection that ends the refusal. Used only by Sample.
	reclaim             func()
	samplesSinceReclaim int
}

// NewMonitor refuses at refusePercent of the limit and admits again below
// refusePercent-hysteresisPercent, a few requests at first (see rampFirst).
// read supplies the readings.
func NewMonitor(refusePercent int, read func() (Usage, error)) (*Monitor, error) {
	if refusePercent <= hysteresisPercent || refusePercent > 100 {
		return nil, fmt.Errorf("memory refuse percent %d: must be between %d and 100", refusePercent, hysteresisPercent+1)
	}
	// The first reading at the mark is collected before it is judged.
	return &Monitor{refuseAt: uint64(refusePercent), admitAt: uint64(refusePercent - hysteresisPercent), read: read,
		samplesSinceReclaim: reclaimEverySamples}, nil
}

// Sample takes one reading and updates the decision. A reading that fails
// leaves the decision as it was, and a ramp under way goes on: readings that
// keep failing must not hold requests to its last step for good. A reading that
// finds no limit any more ends the refusals: there is nothing left to protect the server from, and a
// failed reading would not lift them.
func (m *Monitor) Sample() {
	u, err := m.read()
	if errors.Is(err, ErrNoLimit) {
		m.ramping.Store(false)
		if m.refusing.CompareAndSwap(true, false) {
			stats.MemoryPressureRefusing.Set(0)
			glog.Infof("memory pressure: the container memory limit was removed; admitting data requests again")
		}
		return
	}
	if err != nil || u.Limit == 0 {
		if !m.refusing.Load() {
			m.advanceRamp()
		}
		return
	}
	m.samplesSinceReclaim++
	if m.reclaim != nil && m.samplesSinceReclaim >= reclaimEverySamples &&
		(m.refusing.Load() || u.Used*100 >= u.Limit*m.refuseAt) {
		m.samplesSinceReclaim = 0
		m.reclaim()
		if again, err := m.read(); err == nil && again.Limit != 0 {
			u = again
		}
	}
	stats.MemoryPressureUsedBytes.Set(float64(u.Used))
	stats.MemoryPressureLimitBytes.Set(float64(u.Limit))
	switch {
	case u.Used*100 >= u.Limit*m.refuseAt:
		if m.refusing.CompareAndSwap(false, true) {
			stats.MemoryPressureRefusing.Set(1)
			glog.Warningf("memory pressure: %d of %d MiB in use (>= %d%%); refusing new data requests", u.Used>>20, u.Limit>>20, m.refuseAt)
		}
	case !m.refusing.Load():
		m.advanceRamp()
	case u.Used*100 < u.Limit*m.admitAt:
		m.startRamp()
		m.refusing.Store(false)
		stats.MemoryPressureRefusing.Set(0)
		glog.Infof("memory pressure: %d of %d MiB in use (< %d%%); admitting data requests again", u.Used>>20, u.Limit>>20, m.admitAt)
	}
}

// startRamp comes before refusing is cleared, so no request slips in between.
func (m *Monitor) startRamp() {
	m.rampSize = rampFirst
	m.rampLeft.Store(m.rampSize)
	m.ramping.Store(true)
}

// advanceRamp is called at every sample not at the mark: one at the mark must
// not let more in just before it refuses.
func (m *Monitor) advanceRamp() {
	if !m.ramping.Load() {
		return
	}
	if m.rampSize *= 2; m.rampSize > rampLast {
		m.ramping.Store(false)
		return
	}
	m.rampLeft.Store(m.rampSize)
}

// Admit reports whether to let a new data-carrying request in, and counts it
// against the ramp that follows a refusal. A nil Monitor admits everything.
func (m *Monitor) Admit() bool {
	if m == nil {
		return true
	}
	if m.refusing.Load() {
		return false
	}
	return !m.ramping.Load() || m.rampLeft.Add(-1) >= 0
}

// Refusing reports whether the container is near its memory limit. A nil
// Monitor never refuses. Requests ask Admit instead.
func (m *Monitor) Refusing() bool {
	return m != nil && m.refusing.Load()
}

var (
	global   atomic.Pointer[Monitor]
	startMux sync.Mutex
)

// Start begins sampling this process's cgroup and makes Refusing follow it.
// refusePercent 0 leaves it off. Without a cgroup v2 memory limit on the
// process's own cgroup it logs once and stays off: a limit set only on a
// parent cgroup is not followed. Servers sharing one process share one
// monitor; the first non-zero percentage wins.
func Start(refusePercent int) {
	if refusePercent == 0 {
		return
	}
	startMux.Lock()
	defer startMux.Unlock()
	if global.Load() != nil {
		return
	}
	// Checked before the cgroup is looked for, so a mark the monitor cannot
	// honour stops the server everywhere, not only where there is a limit.
	var dir string
	m, err := NewMonitor(refusePercent, func() (Usage, error) { return ReadCgroup(dir) })
	if err != nil {
		glog.Fatalf("%v", err)
	}
	dir, err = cgroupDir()
	if err == nil {
		_, err = ReadCgroup(dir)
		if errors.Is(err, ErrNoLimit) {
			err = noLimitOn(dir)
		}
	}
	if err != nil {
		glog.Warningf("memory pressure: -memoryRefusePercent=%d ignored: %v", refusePercent, err)
		return
	}
	m.reclaim = debug.FreeOSMemory
	global.Store(m)
	glog.V(0).Infof("memory pressure: refusing new data requests at %d%% of the container memory limit", refusePercent)
	go func() {
		for {
			m.Sample()
			time.Sleep(sampleInterval)
		}
	}()
}

// Enabled reports whether the process-wide monitor is running, so that
// refusals can start at any moment. It is false until Start has succeeded.
func Enabled() bool {
	return global.Load() != nil
}

// Refusing reports whether the process-wide monitor is refusing. It is false
// until Start has succeeded.
func Refusing() bool {
	return global.Load().Refusing()
}

// Admit asks the process-wide monitor whether to let a new data-carrying
// request in. It is true until Start has succeeded.
func Admit() bool {
	return global.Load().Admit()
}

// Override replaces the process-wide monitor and returns a function that puts
// the previous one back. It exists for tests of the servers that consult
// Refusing.
func Override(m *Monitor) (restore func()) {
	previous := global.Swap(m)
	return func() { global.Store(previous) }
}

// Refused counts a request refused for memory pressure by a server
// ("volumeServer", "s3", "filer") and kind ("read", "write", "compact").
func Refused(server, kind string) {
	stats.MemoryPressureRefusedCounter.WithLabelValues(server, kind).Inc()
}

// cgroupDir is this process's cgroup v2 directory. Inside a container the
// cgroup namespace makes that the mount root itself.
func cgroupDir() (string, error) {
	const root = "/sys/fs/cgroup"
	data, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		return "", ErrNoLimit
	}
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		// cgroup v2 has the single entry "0::<path>".
		if rest, ok := strings.CutPrefix(line, "0::"); ok {
			return filepath.Join(root, rest), nil
		}
	}
	return "", ErrNoLimit
}

// noLimitOn explains ErrNoLimit for the cgroup dir: only the process's own
// cgroup is read, so a limit set on a parent cgroup alone is not seen.
func noLimitOn(dir string) error {
	return fmt.Errorf("%w on this process's cgroup %s (a limit set only on a parent cgroup is not followed)", ErrNoLimit, dir)
}

// ReadCgroup reads a cgroup v2 directory's memory.max, memory.current and
// memory.stat. It returns ErrNoLimit only when memory.max is absent or the
// literal "max"; a memory.max that cannot be read is an error like any other,
// so a passing read failure is not taken for a removed limit.
func ReadCgroup(dir string) (Usage, error) {
	limit, err := readLimit(filepath.Join(dir, "memory.max"))
	if err != nil {
		return Usage{}, err
	}
	current, err := readUint(filepath.Join(dir, "memory.current"))
	if err != nil {
		return Usage{}, err
	}
	f, err := os.Open(filepath.Join(dir, "memory.stat"))
	if err != nil {
		return Usage{}, err
	}
	defer f.Close()
	var fileCache, dirty, writeback uint64
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		name, value, ok := strings.Cut(scanner.Text(), " ")
		if !ok {
			continue
		}
		switch name {
		case "inactive_file", "active_file": // not "file": that includes tmpfs, which stays
			pages, _ := strconv.ParseUint(value, 10, 64)
			fileCache += pages
		case "file_dirty":
			dirty, _ = strconv.ParseUint(value, 10, 64)
		case "file_writeback":
			writeback, _ = strconv.ParseUint(value, 10, 64)
		}
	}
	if err := scanner.Err(); err != nil {
		return Usage{}, err
	}
	// Clean file cache is the part reclaim frees at once.
	reclaimable := fileCache - min(fileCache, dirty+writeback)
	return Usage{Used: current - min(current, reclaimable), Limit: limit}, nil
}

func readLimit(path string) (uint64, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, ErrNoLimit
	}
	if err != nil {
		return 0, err
	}
	value := strings.TrimSpace(string(data))
	if value == "max" {
		return 0, ErrNoLimit
	}
	return strconv.ParseUint(value, 10, 64)
}

func readUint(path string) (uint64, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	return strconv.ParseUint(strings.TrimSpace(string(data)), 10, 64)
}
