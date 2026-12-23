package weedtest

import (
	"fmt"
	"math/rand"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// Starts is how many times a cluster that does not start (a server exits or
// never listens, or the cluster is never ready) is started again on fresh
// ports. A port pair is checked free and then released before weed binds
// it; another process on the host (a concurrent job on a shared runner) can
// take it in between. Each server's pair is picked just before that server
// starts, which keeps that window short.
var Starts = 3

// PickPair picks a server's port pair (role "master", "volume", "filer");
// a test replaces it to make a start collide with another process.
var PickPair = func(t testing.TB, used map[int]bool, role string) int {
	t.Helper()
	p, ok := FreeWeedPair(host, used)
	if !ok {
		t.Fatal("no free port pair")
	}
	return p
}

const host = "127.0.0.1"

// Options shape a cluster: the master's volume size limit (MB), the volume
// server's volume count (-max), the contents of a security.toml in the
// cluster's directory ("" for none), and Ready, which reports whether the
// started cluster serves (nil: its filer's gRPC port listens). Volumes, when
// set, replaces the one volume server with one per element, each in its
// data center and rack with its own -max. Filers, when set, replaces the one
// filer with one per element, each in the filer group the element names (a
// name within this cluster); they need a FilerStore, the contents of a
// filer.toml in the cluster's directory, that several filers can share.
type Options struct {
	SizeMB, Max int
	Security    string
	Ready       func(filerGRPC string) error
	Volumes     []Volume
	Filers      []string
	FilerStore  string
}

// Volume is one volume server of a cluster with a topology.
type Volume struct {
	DataCenter, Rack string
	Max              int
}

// Cluster is one started weed cluster.
type Cluster struct {
	Master, FilerHTTP, FilerGRPC string
	Dir                          string   // this start's directory (server logs: <role>.log)
	Starts                       []string // the directory of every start, the discarded ones first
	// VolumeURLs are the volume servers' host:port, in Options.Volumes
	// order (one element without a topology).
	VolumeURLs []string
	// FilerGRPCs are the filers' gRPC host:port, in Options.Filers order;
	// FilerHTTP and FilerGRPC are the first filer's.
	FilerGRPCs []string
	procs      []*proc
	volumes    []*proc
}

type proc struct {
	role      string
	log       *os.File
	cmd       *exec.Cmd
	done      chan struct{}
	err       error // the exit status, set before done closes
	discarded bool  // its start was discarded and its log already reported
}

// Start starts a cluster from the weed binary in dir, starting again on
// fresh ports (Starts times in all) while a start fails; the last failure
// fails t. The servers are stopped when t ends.
func Start(t testing.TB, weed, dir string, o Options) *Cluster {
	t.Helper()
	var starts []string
	for attempt := 1; ; attempt++ {
		at := dir
		if attempt > 1 {
			at = filepath.Join(dir, fmt.Sprintf("start-%d", attempt))
		}
		starts = append(starts, at)
		c, err := startOnce(t, weed, at, o)
		c.Starts = starts
		if err == nil {
			return c
		}
		if attempt >= Starts {
			t.Fatalf("weed start %d of %d failed: %v", attempt, Starts, err)
		}
		t.Logf("weed start %d of %d failed, starting again on fresh ports: %v", attempt, Starts, err)
		c.discard(t)
	}
}

func startOnce(t testing.TB, weed, dir string, o Options) (*Cluster, error) {
	t.Helper()
	c := &Cluster{Dir: dir}
	vols := o.Volumes
	if len(vols) == 0 {
		vols = []Volume{{Max: o.Max}}
	}
	dirs := []string{"m", "f"}
	for i := range vols {
		dirs = append(dirs, volumeDir(i))
	}
	for _, d := range dirs {
		if err := os.MkdirAll(filepath.Join(dir, d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for name, text := range map[string]string{"security.toml": o.Security, "filer.toml": o.FilerStore} {
		if text == "" {
			continue
		}
		if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	used := map[int]bool{}
	mp := PickPair(t, used, "master")
	c.Master = fmt.Sprintf("%s:%d", host, mp)
	m := c.start(t, weed, "master", "master", "-ip="+host, fmt.Sprintf("-port=%d", mp), "-mdir="+filepath.Join(dir, "m"), fmt.Sprintf("-volumeSizeLimitMB=%d", o.SizeMB), "-defaultReplication=000")
	if err := c.listening(m, c.Master, 20*time.Second); err != nil {
		return c, err
	}
	for i, v := range vols {
		vp := PickPair(t, used, "volume")
		role := "volume"
		if i > 0 {
			role = fmt.Sprintf("volume%d", i)
		}
		args := []string{"volume", "-ip=" + host, fmt.Sprintf("-port=%d", vp), "-dir=" + filepath.Join(dir, volumeDir(i)), "-master=" + c.Master, fmt.Sprintf("-max=%d", v.Max)}
		if v.DataCenter != "" {
			args = append(args, "-dataCenter="+v.DataCenter)
		}
		if v.Rack != "" {
			args = append(args, "-rack="+v.Rack)
		}
		c.volumes = append(c.volumes, c.start(t, weed, role, args...))
		c.VolumeURLs = append(c.VolumeURLs, fmt.Sprintf("%s:%d", host, vp))
	}
	filers := o.Filers
	if len(filers) == 0 {
		filers = []string{""}
	}
	// Its own filer group: another cluster's filer that reaches this master
	// (a port pair picked alike) is not counted by this cluster's census.
	group := fmt.Sprintf("swt%016x", rand.Uint64())
	for i, name := range filers {
		fp := PickPair(t, used, "filer")
		role := "filer"
		if i > 0 {
			role = fmt.Sprintf("filer%d", i)
		} else {
			c.FilerHTTP = fmt.Sprintf("%s:%d", host, fp)
			c.FilerGRPC = fmt.Sprintf("%s:%d", host, fp+10000)
		}
		c.FilerGRPCs = append(c.FilerGRPCs, fmt.Sprintf("%s:%d", host, fp+10000))
		f := c.start(t, weed, role, "filer", "-ip="+host, fmt.Sprintf("-port=%d", fp), "-master="+c.Master, "-defaultStoreDir="+filepath.Join(dir, "f"), "-filerGroup="+group+name)
		if err := c.listening(f, c.FilerGRPCs[i], 30*time.Second); err != nil {
			return c, err
		}
	}
	if o.Ready != nil {
		deadline := time.Now().Add(60 * time.Second)
		for {
			err := o.Ready(c.FilerGRPC)
			if err == nil {
				break
			}
			if e := c.exited(); e != nil {
				return c, fmt.Errorf("%w; not ready: %v", e, err)
			}
			if time.Now().After(deadline) {
				return c, fmt.Errorf("the cluster was not ready within 60s: %w", err)
			}
			time.Sleep(500 * time.Millisecond)
		}
	}
	// A server that could not bind its port has exited by now, even when
	// another process answered on that port.
	return c, c.exited()
}

// volumeDir is the i-th volume server's directory ("v" for the first, as
// a cluster without a topology has always used).
func volumeDir(i int) string {
	if i == 0 {
		return "v"
	}
	return fmt.Sprintf("v%d", i)
}

// StopVolume kills the i-th volume server (Options.Volumes order) and waits
// for its exit. It stays stopped; the cluster's cleanup still reaps it.
func (c *Cluster) StopVolume(i int) error {
	if i < 0 || i >= len(c.volumes) {
		return fmt.Errorf("weedtest: no volume server %d (have %d)", i, len(c.volumes))
	}
	if !c.volumes[i].stop() {
		return fmt.Errorf("weedtest: volume server %d did not exit after kill", i)
	}
	return nil
}

// start launches one server of this start; it is stopped when t ends.
func (c *Cluster) start(t testing.TB, weed, role string, args ...string) *proc {
	t.Helper()
	logf, err := os.Create(filepath.Join(c.Dir, role+".log"))
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(weed, args...)
	cmd.Stdout, cmd.Stderr, cmd.Dir = logf, logf, c.Dir
	if err := cmd.Start(); err != nil {
		t.Fatalf("start weed %s: %v", role, err)
	}
	p := &proc{role: role, log: logf, cmd: cmd, done: make(chan struct{})}
	go func() {
		p.err = cmd.Wait()
		close(p.done)
	}()
	c.procs = append(c.procs, p)
	t.Cleanup(func() {
		if !p.stop() {
			t.Errorf("weed %s did not exit after kill", role)
		}
		p.log.Close()
		if t.Failed() && !p.discarded {
			t.Logf("---- %s log tail (%s) ----\n%s", role, c.Dir, p.tail())
		}
	})
	return p
}

// listening waits until addr accepts a connection while p runs.
func (c *Cluster) listening(p *proc, addr string, d time.Duration) error {
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		select {
		case <-p.done:
			return fmt.Errorf("weed %s exited (%v) before %s listened", p.role, p.err, addr)
		default:
		}
		if conn, err := net.DialTimeout("tcp", addr, 200*time.Millisecond); err == nil {
			conn.Close()
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("weed %s: %s not listening after %v", p.role, addr, d)
}

// exited reports a server of this start that has already exited.
func (c *Cluster) exited() error {
	for _, p := range c.procs {
		select {
		case <-p.done:
			return fmt.Errorf("weed %s exited (%v)", p.role, p.err)
		default:
		}
	}
	return nil
}

// discard stops a start that failed and logs each server's log tail.
func (c *Cluster) discard(t testing.TB) {
	t.Helper()
	for _, p := range c.procs {
		if !p.stop() {
			t.Errorf("weed %s did not exit after kill", p.role)
		}
		p.discarded = true
		t.Logf("---- discarded start: %s log tail (%s) ----\n%s", p.role, c.Dir, p.tail())
	}
}

// stop kills the server and waits for its exit; false when it did not exit
// within 5 s.
func (p *proc) stop() bool {
	_ = p.cmd.Process.Kill()
	select {
	case <-p.done:
		return true
	case <-time.After(5 * time.Second):
		return false
	}
}

func (p *proc) tail() []byte {
	b, _ := os.ReadFile(p.log.Name())
	if len(b) > 4000 {
		b = b[len(b)-4000:]
	}
	return b
}
