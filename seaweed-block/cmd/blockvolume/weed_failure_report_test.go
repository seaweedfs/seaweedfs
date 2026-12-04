package main_test

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
)

// weedServer is one weed server of a test cluster: its name, its log file,
// and whether it exited (with its status).
type weedServer struct {
	name, log string
	exited    bool
	err       error
}

// weedState names each server, by name, as running or exited with its status.
func weedState(servers []weedServer) string {
	s := append([]weedServer(nil), servers...)
	sort.Slice(s, func(i, j int) bool { return s[i].name < s[j].name })
	parts := make([]string, 0, len(s))
	for _, x := range s {
		switch {
		case !x.exited:
			parts = append(parts, x.name+" running")
		case x.err != nil:
			parts = append(parts, fmt.Sprintf("%s exited (%v)", x.name, x.err))
		default:
			parts = append(parts, x.name+" exited (status 0)")
		}
	}
	return strings.Join(parts, ", ")
}

// weedReportTails: the master's and the volume server's last lines a report
// carries, the volume server last. With a header each they are the 20
// continuation lines the CI summary keeps of one message.
var weedReportTails = []struct {
	name  string
	lines int
}{{"master", 8}, {"volume", 10}}

// weedFailureReport is a failed test's evidence of its cluster: the state of
// each server, then the master's and the volume server's last log lines.
func weedFailureReport(servers []weedServer) string {
	var b strings.Builder
	fmt.Fprintf(&b, "weed cluster at the failure: %s\n", weedState(servers))
	for _, tail := range weedReportTails {
		for _, s := range servers {
			if s.name != tail.name {
				continue
			}
			fmt.Fprintf(&b, "%s, last %d lines:\n", s.name, tail.lines)
			for _, l := range lastLogLines(s.log, tail.lines) {
				b.WriteString(l + "\n")
			}
		}
	}
	return b.String()
}

// weedCleanupT is what registerWeedReport needs of a test.
type weedCleanupT interface {
	Cleanup(func())
	Failed() bool
	Log(args ...any)
}

// registerWeedReport registers the cluster's failure report. Called right
// after each server's own stop cleanup is registered, the latest registration
// runs before every stop (cleanups run last-in first-out), so the report sees
// each server as the failure left it, whenever the test fails, also while the
// cluster is still starting. once makes it one report per cluster; skip
// drops the report of a start attempt that was discarded (its failure message
// already carried one).
func registerWeedReport(t weedCleanupT, once *sync.Once, skip func() bool, servers func() []weedServer) {
	t.Cleanup(func() {
		if !t.Failed() || skip() {
			return
		}
		once.Do(func() { t.Log(weedFailureReport(servers())) })
	})
}

// weedStartFailure is the message of a failed start attempt, with the
// cluster's evidence taken before its servers are stopped.
func weedStartFailure(attempt, starts int, err error, servers []weedServer) string {
	return fmt.Sprintf("weed start %d of %d did not start: %v; %s", attempt, starts, err, weedFailureReport(servers))
}

// lastLogLines is the last n lines of the log at path (one line naming the
// error when it cannot be read).
func lastLogLines(path string, n int) []string {
	data, err := os.ReadFile(path)
	if err != nil {
		return []string{fmt.Sprintf("(log not readable: %v)", err)}
	}
	lines := strings.Split(strings.TrimRight(string(data), "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return lines
}

// fakeWeedLog writes a log of n numbered lines for name.
func fakeWeedLog(t *testing.T, dir, name string, n int) string {
	t.Helper()
	var b strings.Builder
	for i := 1; i <= n; i++ {
		fmt.Fprintf(&b, "%s line %d\n", name, i)
	}
	path := filepath.Join(dir, name+".log")
	if err := os.WriteFile(path, []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

// A failed test's evidence names each weed server as running or exited with
// its status, then the master's and the volume server's last lines (the
// volume server last, inside the 20 continuation lines the CI summary keeps).
func TestWeedFailureReportNamesEachServerAndItsTail(t *testing.T) {
	dir := t.TempDir()
	servers := []weedServer{
		{name: "volume", log: fakeWeedLog(t, dir, "volume", 30), exited: true, err: errors.New("signal: killed")},
		{name: "master", log: fakeWeedLog(t, dir, "master", 30)},
		{name: "filer", log: fakeWeedLog(t, dir, "filer", 30)},
	}
	if got, want := weedState(servers), "filer running, master running, volume exited (signal: killed)"; got != want {
		t.Fatalf("state %q, want %q", got, want)
	}
	lines := strings.Split(strings.TrimRight(weedFailureReport(servers), "\n"), "\n")
	if len(lines) < 2 || !strings.Contains(lines[0], weedState(servers)) {
		t.Fatalf("report does not open with the state: %q", lines)
	}
	cont := strings.Join(lines[1:], "\n")
	if len(lines)-1 > 20 {
		t.Fatalf("%d continuation lines: the CI summary keeps the last 20", len(lines)-1)
	}
	if lines[len(lines)-1] != "volume line 30" || !strings.Contains(cont, "master line 30") {
		t.Fatalf("report does not end with the volume server's last line or lacks the master's: %q", lines)
	}
	if strings.Contains(cont, "volume line 1\n") || strings.Contains(cont, "filer line") {
		t.Fatalf("report holds a whole log or the filer's: %q", lines)
	}
}

// A start that fails (a server never listened, or every attempt failed) is
// reported with the same evidence, taken before its servers are stopped: the
// state of each server and the master's and the volume server's last lines.
func TestWeedStartFailureCarriesTheReport(t *testing.T) {
	dir := t.TempDir()
	servers := []weedServer{
		{name: "master", log: fakeWeedLog(t, dir, "master", 30)},
		{name: "volume", log: fakeWeedLog(t, dir, "volume", 30), exited: true, err: errors.New("exit status 1")},
	}
	msg := weedStartFailure(2, 3, errors.New("volume never listened"), servers)
	for _, want := range []string{"start 2 of 3", "volume never listened", weedState(servers), "master line 30", "volume line 30"} {
		if !strings.Contains(msg, want) {
			t.Fatalf("start failure %q lacks %q", msg, want)
		}
	}
}

// fakeCleanupT records cleanups and runs them last-in first-out, as testing.T.
type fakeCleanupT struct {
	cleanups []func()
	failed   bool
	logs     []string
}

func (f *fakeCleanupT) Cleanup(fn func()) { f.cleanups = append(f.cleanups, fn) }
func (f *fakeCleanupT) Failed() bool      { return f.failed }
func (f *fakeCleanupT) Log(args ...any)   { f.logs = append(f.logs, fmt.Sprint(args...)) }
func (f *fakeCleanupT) finish() {
	for i := len(f.cleanups) - 1; i >= 0; i-- {
		f.cleanups[i]()
	}
}

// A test that fails while its cluster is still starting (a t.Fatal after the
// servers are up but before the start returns) gets one report, taken before
// any server is stopped: the report is registered after each server's own
// stop cleanup, once per cluster.
func TestWeedReportCoversAFailureDuringTheStart(t *testing.T) {
	dir := t.TempDir()
	ft := &fakeCleanupT{}
	alive := map[string]bool{}
	var once sync.Once
	servers := func() []weedServer {
		var out []weedServer
		for _, n := range []string{"master", "volume", "filer"} {
			if _, started := alive[n]; started {
				out = append(out, weedServer{name: n, log: fakeWeedLog(t, dir, n, 3), exited: !alive[n], err: errors.New("signal: killed")})
			}
		}
		return out
	}
	for _, n := range []string{"master", "volume", "filer"} {
		alive[n] = true
		ft.Cleanup(func() { alive[n] = false }) // the server's own stop cleanup
		registerWeedReport(ft, &once, func() bool { return false }, servers)
	}
	ft.failed = true // e.g. the filer front's listener fails before the start returns
	ft.finish()
	if len(ft.logs) != 1 || !strings.Contains(ft.logs[0], "filer running, master running, volume running") {
		t.Fatalf("reports %q: want one, with every server still running", ft.logs)
	}
}
