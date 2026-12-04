//go:build linux

// Package fuse_handover tests, with real FUSE, a real weed mini and real weed
// mount processes, that a running mount can be taken over by a new weed mount
// process without unmounting.
//
// Run it with a weed binary built from the tree:
//
//	go build -o /tmp/weed-handover ./weed
//	WEED_BINARY=/tmp/weed-handover go test ./test/fuse_handover/ -count=1 -v
package fuse_handover

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

var unixNs = regexp.MustCompile(`unix_ns=(\d+)`)

func logNs(t *testing.T, p *weedProc, marker string) int64 {
	t.Helper()
	line, err := p.waitLog(marker, 30*time.Second)
	require.NoError(t, err)
	m := unixNs.FindStringSubmatch(line)
	require.NotNil(t, m, "no timestamp in %q", line)
	ns, err := strconv.ParseInt(m[1], 10, 64)
	require.NoError(t, err)
	return ns
}

type mountSetup struct {
	c                *cluster
	mnt              string
	handoverSock     string
	localSock, cache string
	env              []string
	gen              int
}

func newMountSetup(c *cluster) *mountSetup {
	return &mountSetup{
		c: c, mnt: filepath.Join(c.base, "mnt"),
		// The handover socket is derived from the local socket.
		handoverSock: filepath.Join(c.base, "local.handover.sock"),
		localSock:    filepath.Join(c.base, "local.sock"),
		cache:        filepath.Join(c.base, "cache"),
		env:          []string{stopTimeoutEnv + "=3s"},
	}
}

func (m *mountSetup) args(extra ...string) []string {
	return m.c.mountArgs(m.mnt, m.localSock, m.cache, extra...)
}

func (m *mountSetup) name() string { m.gen++; return fmt.Sprintf("mount%d", m.gen) }

// takeover starts a new mount on the live directory, with the same options,
// waits until it serves and the old one has exited, and returns the new
// process and the pause between the old one stopping to read requests and the
// new one serving.
func (m *mountSetup) takeover(t *testing.T, old *weedProc) (*weedProc, time.Duration) {
	t.Helper()
	p := m.c.start(m.name(), m.env, m.args()...)
	_, err := p.waitLog("taking the mount over", 30*time.Second)
	require.NoError(t, err, "%s did not see the live mount:\n%s", p.name, tail(p.log(), 30))
	served := logNs(t, p, "handover: serving")
	stopped := logNs(t, old, "handover: stop begin")
	_, err = p.waitLog("handover: listening on", 30*time.Second)
	require.NoError(t, err, "%s", tail(p.log(), 30))
	exitErr, ok := old.wait(30 * time.Second)
	require.True(t, ok, "the old process %s did not exit:\n%s", old.name, tail(old.log(), 30))
	require.NoError(t, exitErr, "the old process %s must exit 0:\n%s", old.name, tail(old.log(), 30))
	return p, time.Duration(served - stopped)
}

func waitWritable(t *testing.T, mnt string) {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	probe := filepath.Join(mnt, ".probe")
	for {
		err := withinTimeout(10*time.Second, func() error {
			if err := os.WriteFile(probe, []byte("probe"), 0o644); err != nil {
				return err
			}
			b, err := os.ReadFile(probe)
			if err == nil && string(b) != "probe" {
				err = fmt.Errorf("read back %q", b)
			}
			return err
		})
		if err == nil {
			os.Remove(probe)
			return
		}
		require.True(t, time.Now().Before(deadline), "mount not writable: %v", err)
		time.Sleep(500 * time.Millisecond)
	}
}

func TestHandoverEndToEnd(t *testing.T) {
	c := startCluster(t)
	m := newMountSetup(c)

	a := c.start(m.name(), m.env, m.args()...)
	require.NoError(t, waitMounted(a, m.mnt, 60*time.Second))
	_, err := a.waitLog("handover: listening on", 30*time.Second)
	require.NoError(t, err)
	waitWritable(t, m.mnt)

	before, ok := mountAt(m.mnt)
	require.True(t, ok)
	var st0 syscall.Stat_t
	require.NoError(t, syscall.Stat(m.mnt, &st0))

	w := &workloads{t: t, mnt: m.mnt, stop: make(chan struct{})}
	w.setup()
	w.start()
	time.Sleep(time.Second)

	b, pause1 := m.takeover(t, a)
	t.Logf("handover 1: pause %v (stop begin in %s to serving in %s)", pause1, a.name, b.name)
	w.afterHandover(1)
	time.Sleep(time.Second)

	cp, pause2 := m.takeover(t, b)
	t.Logf("handover 2: pause %v (stop begin in %s to serving in %s)", pause2, b.name, cp.name)
	w.afterHandover(2)
	time.Sleep(time.Second)

	w.finish()
	t.Logf("longest append gap %v, longest stat of the mount %v, appended %d lines, read %d MiB in %d passes, %d walks",
		time.Duration(w.appendGap.Load()), time.Duration(w.probeMax.Load()),
		w.appended.Load(), w.readerBytes.Load()>>20, w.readerPass.Load(), w.walkPasses.Load())

	// The mount was never unmounted.
	after, ok := mountAt(m.mnt)
	require.True(t, ok)
	require.Equal(t, before.id, after.id, "mount id in /proc/self/mountinfo")
	var st1 syscall.Stat_t
	require.NoError(t, syscall.Stat(m.mnt, &st1))
	require.Equal(t, st0.Dev, st1.Dev, "st_dev of the mount")

	// Only the live process keeps a cache directory: <id>.t<pid>.
	entries, err := os.ReadDir(m.cache)
	require.NoError(t, err)
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	require.Len(t, names, 1, "cache directories left: %v", names)
	require.True(t, strings.Contains(names[0], ".t"+strconv.Itoa(cp.cmd.Process.Pid)+"-"), "cache directory %s of process %d", names[0], cp.cmd.Process.Pid)

	// The new process's subscription replaced the old one's at once.
	for _, p := range []*weedProc{b, cp} {
		require.NotContains(t, p.log(), "duplicated local subscription", "%s had to retry its metadata subscription", p.name)
	}

	// The sockets belong to the live process.
	for _, sock := range []string{m.handoverSock, m.localSock} {
		fi, err := os.Stat(sock)
		require.NoError(t, err, "%s was unlinked by an exiting process", sock)
		require.NotZero(t, fi.Mode()&os.ModeSocket)
	}

	// A handover that is refused leaves the mount working and the old process
	// serving: a SETLKW is blocked in it, which is refused before anything
	// pauses.
	lockFile := filepath.Join(m.mnt, "refuse.lock")
	require.NoError(t, os.WriteFile(lockFile, []byte("x"), 0o644))
	p1 := startHelper(t, m.mnt, "holdposix", lockFile)
	line, err := p1.line(20 * time.Second)
	require.NoError(t, err)
	require.Equal(t, "locked", line)
	p2 := startHelper(t, m.mnt, "setlkw", lockFile)
	waitBlockedInFuse(t, p2.cmd.Process.Pid)

	stopsBeforeRefusal := strings.Count(cp.log(), "handover: stop begin")
	d := c.start(m.name(), m.env, m.args()...)
	exitErr, ok := d.wait(60 * time.Second)
	require.True(t, ok, "the refused takeover did not exit:\n%s", tail(d.log(), 30))
	var ee *exec.ExitError
	require.ErrorAs(t, exitErr, &ee, "a refused takeover must exit non-zero")
	require.NotZero(t, ee.ExitCode())
	require.Contains(t, d.log(), "refused the handover")
	require.Contains(t, d.log(), "lock requests are blocked")
	require.Contains(t, d.log(), "keeps serving it")
	require.Equal(t, stopsBeforeRefusal, strings.Count(cp.log(), "handover: stop begin"), "the running mount paused although a lock request was blocked in it")
	t.Logf("refused takeover exits %d: %s", ee.ExitCode(), lastMatching(d.log(), "refused the handover"))

	exited, _ := cp.exited()
	require.False(t, exited, "the old process must keep serving after a refusal")
	require.Contains(t, cp.log(), "this mount keeps serving")
	again, ok := mountAt(m.mnt)
	require.True(t, ok)
	require.Equal(t, before.id, again.id)
	require.NoError(t, os.WriteFile(filepath.Join(m.mnt, "after-refusal.txt"), []byte("still here"), 0o644))
	got, err := os.ReadFile(filepath.Join(m.mnt, "after-refusal.txt"))
	require.NoError(t, err)
	require.Equal(t, "still here", string(got))

	// The blocked SETLKW completes when the lock is released.
	p1.stdin.Close()
	line, err = p2.line(20 * time.Second)
	require.NoError(t, err)
	require.Equal(t, "locked", line, "the blocked SETLKW after the refusal")
	p2.stdin.Close()
	p1.cmd.Wait()
	p2.cmd.Wait()

	// With nothing blocked, a handover goes through after the refusal.
	e, pause3 := m.takeover(t, cp)
	t.Logf("handover 3, after a refusal: pause %v", pause3)
	got, err = os.ReadFile(filepath.Join(m.mnt, "after-refusal.txt"))
	require.NoError(t, err)
	require.Equal(t, "still here", string(got))

	// A new mount with other options is refused before the running one
	// pauses, and exits non-zero; the running mount serves on.
	stopsBefore := strings.Count(e.log(), "handover: stop begin")
	f := c.start(m.name(), m.env, m.args("-writebackCache")...)
	exitErr, ok = f.wait(60 * time.Second)
	require.True(t, ok, "the takeover with other options did not exit:\n%s", tail(f.log(), 30))
	require.ErrorAs(t, exitErr, &ee, "a refused takeover must exit non-zero")
	require.Contains(t, f.log(), "options differ")
	require.Equal(t, stopsBefore, strings.Count(e.log(), "handover: stop begin"), "the running mount paused for a successor with other options")
	exited, _ = e.exited()
	require.False(t, exited, "the running mount must keep serving")
	t.Logf("takeover with other options: %s", lastMatching(f.log(), "options differ"))

	// A clean stop of the live process unmounts.
	terminate(e)
	// weed unmounts through "fusermount", which a host with only fusermount3
	// does not have, and the test's own mmap keeps the mount busy: finish it
	// lazily if weed could not.
	if _, ok := mountAt(m.mnt); ok {
		t.Logf("the mount outlived its last process (weed's own unmount: %s)", lastMatching(e.log(), "failed to unmount"))
		exec.Command("fusermount3", "-uz", m.mnt).Run()
	}
	require.Eventually(t, func() bool { _, ok := mountAt(m.mnt); return !ok }, 20*time.Second, 100*time.Millisecond, "mount still present after the last process stopped")
}

func lastMatching(log, substr string) string {
	last := ""
	for _, l := range strings.Split(log, "\n") {
		if strings.Contains(l, substr) {
			last = l
		}
	}
	return last
}

// waitBlockedInFuse waits until a thread of the process sleeps in a FUSE
// request, so that the lock request it makes has reached the mount, then a
// little longer for the mount to have read it. Without a readable wchan it
// waits a second, as a fallback.
func waitBlockedInFuse(t *testing.T, pid int) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		threads, _ := filepath.Glob(fmt.Sprintf("/proc/%d/task/*/wchan", pid))
		for _, path := range threads {
			if b, err := os.ReadFile(path); err == nil && (strings.Contains(string(b), "fuse") || strings.Contains(string(b), "request_wait_answer")) {
				time.Sleep(300 * time.Millisecond)
				return
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Logf("no thread of %d was seen waiting in FUSE; going on after a second", pid)
	time.Sleep(time.Second)
}
