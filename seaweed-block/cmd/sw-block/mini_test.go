package main

import (
	"bytes"
	"context"
	"io"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// TestMain lets the test binary stand in for blockmaster and blockvolume:
// with SWB_MINI_FAKE_CHILD set it listens on the ports its flags name and
// waits for SIGTERM (or, with SWB_MINI_FAKE_CHILD=die-<name>, the named
// child exits a moment after it is ready).
func TestMain(m *testing.M) {
	if mode := os.Getenv("SWB_MINI_FAKE_CHILD"); mode != "" {
		os.Exit(fakeMiniChild(mode))
	}
	os.Exit(m.Run())
}

func fakeMiniChild(mode string) int {
	name := filepath.Base(os.Args[0])
	var ls []net.Listener
	for i, a := range os.Args {
		if (a == "--listen" || a == "--status-addr" || a == "--nvme-listen") && i+1 < len(os.Args) {
			l, err := net.Listen("tcp", os.Args[i+1])
			if err != nil {
				return 3
			}
			ls = append(ls, l)
		}
	}
	defer func() {
		for _, l := range ls {
			l.Close()
		}
	}()
	term := make(chan os.Signal, 1)
	signal.Notify(term, syscall.SIGTERM)
	if mode == "die-"+name {
		time.Sleep(500 * time.Millisecond)
		return 9
	}
	<-term
	return 0
}

// The standalone page's swb_start block, as flag -> value (a flag without a
// value maps to "").
func pageFlags(t *testing.T, binary string) map[string]string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "..", "docs", "standalone-deployment.md"))
	if err != nil {
		t.Fatal(err)
	}
	doc := strings.ReplaceAll(string(b), "\r\n", "\n")
	i := strings.Index(doc, "../"+binary+" ")
	if i < 0 {
		t.Fatalf("no ../%s command in the page", binary)
	}
	line := doc[i:]
	end := strings.Index(line, "&\n")
	if end < 0 {
		t.Fatalf("../%s command has no end", binary)
	}
	cmd := strings.ReplaceAll(line[:end], "\\\n", " ")
	cmd = cmd[:strings.Index(cmd, ">")]
	return flagMap(strings.Fields(cmd)[1:])
}

func flagMap(args []string) map[string]string {
	out := map[string]string{}
	for i := 0; i < len(args); i++ {
		if !strings.HasPrefix(args[i], "--") {
			continue
		}
		v := ""
		if i+1 < len(args) && !strings.HasPrefix(args[i+1], "--") {
			v = strings.Trim(args[i+1], `"`)
			i++
		}
		out[args[i-boolToInt(v != "")]] = v
	}
	return out
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// isPath reports whether a page value is a path (mini puts paths under its
// --dir instead of the page's ./).
func isPath(v string) bool { return strings.HasPrefix(v, "./") }

// Without weed, mini runs blockmaster and blockvolume with exactly the
// standalone page's swb_start flags: the same names and, apart from paths
// (under --dir) and the size-derived block count, the same values.
func TestMiniWalstoreFlagsAreThePage(t *testing.T) {
	cfg := miniConfig{Dir: "/tmp/m", NQN: "nqn.2026-05.io.seaweedfs:v1", SizeBytes: 256 << 20, Ports: defaultMiniPorts}
	for _, c := range []struct {
		binary string
		args   []string
	}{
		{"blockmaster", miniMasterArgs(cfg, false)},
		{"blockvolume", miniVolumeArgs(cfg, false, "")},
	} {
		page, got := pageFlags(t, c.binary), flagMap(c.args)
		for f, pv := range page {
			gv, ok := got[f]
			switch {
			case !ok:
				t.Errorf("%s: the page passes %s; mini does not", c.binary, f)
			case f == "--nvme-subsysnqn" && pv == "$NQN":
				if gv != cfg.NQN {
					t.Errorf("%s %s: mini %q, want the NQN %q", c.binary, f, gv, cfg.NQN)
				}
			case isPath(pv):
				if !strings.HasPrefix(gv, filepath.Clean(cfg.Dir)) {
					t.Errorf("%s %s: mini %q is not under --dir", c.binary, f, gv)
				}
			case gv != pv:
				t.Errorf("%s %s: mini %q, the page %q", c.binary, f, gv, pv)
			}
		}
		for f := range got {
			if _, ok := page[f]; !ok {
				t.Errorf("%s: mini passes %s; the page's swb_start does not", c.binary, f)
			}
		}
	}
}

// With weed, every flag mini passes is one the page documents.
func TestMiniChunkFlagsAreDocumented(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("..", "..", "docs", "standalone-deployment.md"))
	if err != nil {
		t.Fatal(err)
	}
	doc := string(b)
	cfg := miniConfig{Dir: "/tmp/m", NQN: "n", SizeBytes: 256 << 20, Ports: defaultMiniPorts}
	for _, args := range [][]string{miniMasterArgs(cfg, true), miniVolumeArgs(cfg, true, "00112233445566778899aabbccddeeff")} {
		for f := range flagMap(args) {
			if !strings.Contains(doc, "`"+f) && !strings.Contains(doc, f+" ") {
				t.Errorf("mini passes %s, which the standalone page does not document", f)
			}
		}
	}
}

func TestMiniSize(t *testing.T) {
	for in, want := range map[string]uint64{"256MiB": 256 << 20, "1GiB": 1 << 30, "4096": 4096, "2M": 2 << 20} {
		if got, err := parseSize(in); err != nil || got != want {
			t.Errorf("parseSize(%q) = %d %v, want %d", in, got, err, want)
		}
	}
	for _, in := range []string{"", "0", "-1MiB", "100", "1.5GiB", "abc"} {
		if _, err := parseSize(in); err == nil {
			t.Errorf("parseSize(%q) accepted", in)
		}
	}
}

// fakeBin makes a directory whose blockmaster and blockvolume are copies of
// the test binary (see TestMain).
func fakeBin(t *testing.T) string {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(self)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for _, n := range []string{"blockmaster", "blockvolume"} {
		if err := os.WriteFile(filepath.Join(dir, n), raw, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func freePorts(t *testing.T) miniPorts {
	t.Helper()
	var ps []int
	var ls []net.Listener
	for i := 0; i < 9; i++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		ls = append(ls, l)
		ps = append(ps, l.Addr().(*net.TCPAddr).Port)
	}
	for _, l := range ls {
		l.Close()
	}
	return miniPorts{Master: ps[0], Data: ps[1], Ctrl: ps[2], Status: ps[3], NVMe: ps[4], WeedMaster: ps[5], WeedFiler: ps[6], WeedFG: ps[7], WeedVolume: ps[8]}
}

// The refusals happen before anything starts: an existing --dir without
// --reuse, a missing binary, a busy port. Without weed the banner comes
// first.
func TestMiniRefusesBeforeStarting(t *testing.T) {
	t.Setenv("PATH", t.TempDir()) // no weed on PATH
	bin := fakeBin(t)
	base := func() miniConfig {
		return miniConfig{Dir: filepath.Join(t.TempDir(), "run"), Bin: bin, NQN: "n", SizeBytes: 1 << 20, Ports: freePorts(t)}
	}
	t.Run("existing dir", func(t *testing.T) {
		c := base()
		if err := os.MkdirAll(c.Dir, 0o755); err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		code, err := mini(context.Background(), c, &out, io.Discard)
		if code == 0 || err == nil || !strings.Contains(err.Error(), "--reuse") {
			t.Fatalf("existing dir: code %d err %v; want a refusal naming --reuse", code, err)
		}
		if !strings.HasPrefix(out.String(), miniBanner()) {
			t.Fatalf("the fallback banner is not the first output:\n%s", out.String())
		}
	})
	t.Run("missing binary", func(t *testing.T) {
		c := base()
		c.Bin = t.TempDir()
		if code, err := mini(context.Background(), c, io.Discard, io.Discard); code == 0 || err == nil || !strings.Contains(err.Error(), "blockmaster") {
			t.Fatalf("missing blockmaster: code %d err %v", code, err)
		}
	})
	t.Run("busy port", func(t *testing.T) {
		c := base()
		l, err := net.Listen("tcp", loopback(c.Ports.NVMe))
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
		code, err := mini(context.Background(), c, io.Discard, io.Discard)
		if code == 0 || err == nil || !strings.Contains(err.Error(), strconv.Itoa(c.Ports.NVMe)) {
			t.Fatalf("busy port: code %d err %v", code, err)
		}
		if _, err := os.Stat(c.Dir); err == nil {
			t.Fatal("a refused start created --dir")
		}
	})
}

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func waitOutput(t *testing.T, out *syncBuf, want string) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !strings.Contains(out.String(), want) {
		if time.Now().After(deadline) {
			t.Fatalf("no %q in mini's output:\n%s", want, out.String())
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// pidsOf returns the pid of each "+ <bin>/<name>" child mini started, from
// the stop lines it printed.
var stoppedRE = regexp.MustCompile(`stopping (\w+) \(pid (\d+)\)`)

// Ctrl-C stops every child, the last started first, and leaves none running;
// mini prints each command before it runs it and the connect command, which
// it does not run.
func TestMiniInterruptStopsEveryChild(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("signals and listening children: Linux")
	}
	t.Setenv("PATH", t.TempDir())
	t.Setenv("SWB_MINI_FAKE_CHILD", "serve")
	c := miniConfig{Dir: filepath.Join(t.TempDir(), "run"), Bin: fakeBin(t), NQN: "nqn.test:v1", SizeBytes: 1 << 20, Ports: freePorts(t)}
	ctx, cancel := context.WithCancel(context.Background())
	out := &syncBuf{}
	done := make(chan int, 1)
	go func() { code, _ := mini(ctx, c, out, io.Discard); done <- code }()
	waitOutput(t, out, "sw-block mini: running")
	for _, want := range []string{"+ " + filepath.Join(c.Bin, "blockmaster") + " ", "+ " + filepath.Join(c.Bin, "blockvolume") + " ", "sudo nvme connect -t tcp -a 127.0.0.1 -s " + strconv.Itoa(c.Ports.NVMe) + " -n nqn.test:v1", "sudo nvme disconnect -n nqn.test:v1",
		"sw-block mini: no chunk store: snapshots unavailable", "trial setup: one host, loopback, no authentication"} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("output lacks %q:\n%s", want, out.String())
		}
	}
	cancel()
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("interrupted mini exited %d", code)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("mini did not stop")
	}
	for _, want := range []string{"if v1 is connected: unmount it, then sudo nvme disconnect -n nqn.test:v1", "The data stays in " + c.Dir, "--reuse starts it again"} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("at stop, output lacks %q:\n%s", want, out.String())
		}
	}
	if strings.Contains(out.String(), "cluster.check") || strings.Contains(out.String(), "sw-block shell") {
		t.Fatal("mini prints a check or a shell this binary does not have")
	}
	stops := stoppedRE.FindAllStringSubmatch(out.String(), -1)
	if len(stops) != 2 || stops[0][1] != "blockvolume" || stops[1][1] != "blockmaster" {
		t.Fatalf("stop order %v; want blockvolume then blockmaster", stops)
	}
	for _, s := range stops {
		pid, _ := strconv.Atoi(s[2])
		if processAlive(pid) {
			t.Fatalf("%s (pid %d) still runs after mini stopped", s[1], pid)
		}
	}
}

// A child that exits stops the others, and mini exits non-zero.
func TestMiniDeadChildStopsTheRest(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("signals and listening children: Linux")
	}
	t.Setenv("PATH", t.TempDir())
	t.Setenv("SWB_MINI_FAKE_CHILD", "die-blockvolume")
	c := miniConfig{Dir: filepath.Join(t.TempDir(), "run"), Bin: fakeBin(t), NQN: "n", SizeBytes: 1 << 20, Ports: freePorts(t)}
	out := &syncBuf{}
	code, err := mini(context.Background(), c, out, io.Discard)
	if code == 0 || err == nil || !strings.Contains(err.Error(), "blockvolume") {
		t.Fatalf("a dead blockvolume: code %d err %v; want a non-zero exit naming it", code, err)
	}
	stops := stoppedRE.FindAllStringSubmatch(out.String(), -1)
	if len(stops) != 1 || stops[0][1] != "blockmaster" {
		t.Fatalf("stopped %v; want blockmaster stopped after blockvolume died", stops)
	}
	pid, _ := strconv.Atoi(stops[0][2])
	if processAlive(pid) {
		t.Fatalf("blockmaster (pid %d) still runs", pid)
	}
}

// processAlive reports whether pid still runs (signal 0).
func processAlive(pid int) bool {
	p, err := os.FindProcess(pid)
	if err != nil {
		return false
	}
	return p.Signal(syscall.Signal(0)) == nil
}

// Every sw-block command mini prints is one this binary parses: run against
// ports where nothing listens, it may fail to connect, never on its flags.
// A control with an unknown flag shows the check sees a flag error.
func TestMiniPrintedCommandsParse(t *testing.T) {
	c := miniConfig{Dir: t.TempDir(), NQN: "n", SizeBytes: 1 << 20, Ports: freePorts(t)}
	cmds := miniCommands(c, true)
	if len(cmds) == 0 {
		t.Fatal("no commands")
	}
	flagError := func(args []string) (bool, string) {
		var errb bytes.Buffer
		run(args, io.Discard, &errb)
		e := errb.String()
		return strings.Contains(e, "flag provided but not defined") || strings.Contains(e, "usage:"), e
	}
	for _, args := range cmds {
		if bad, e := flagError(args); bad {
			t.Errorf("sw-block %s: refused its own flags: %s", strings.Join(args, " "), e)
		}
	}
	if bad, _ := flagError(append(append([]string{}, cmds[0]...), "--no-such-flag")); !bad {
		t.Fatal("control: an unknown flag was not reported as a flag error")
	}
	if miniCommands(c, false) != nil {
		t.Fatal("without weed mini prints sw-block commands that need a chunk store")
	}
}
