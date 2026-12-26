//go:build linux

package nvme_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
	"github.com/seaweedfs/seaweed-block/internal/weedtest"
)

// kernelSudo runs one root command through sudo -n.
func kernelSudo(t *testing.T, args ...string) []byte {
	t.Helper()
	out, err := exec.Command("sudo", append([]string{"-n"}, args...)...).CombinedOutput()
	if err != nil {
		t.Fatalf("sudo %s: %v: %s", strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return out
}

var (
	kernelNamespace  = regexp.MustCompile(`^nvme[0-9]+n[0-9]+$`)
	kernelController = regexp.MustCompile(`^nvme[0-9]+$`)
)

// kernelDevice resolves the block device of the ONE subsystem whose NQN is
// nqn, read from sysfs; it never takes a device by name, and it refuses the
// boot disk's subsystem (nvme-subsys0) outright. ok is false while the
// device has not appeared.
func kernelDevice(t *testing.T, nqn string) (dev string, ok bool) {
	t.Helper()
	subs, _ := filepath.Glob("/sys/class/nvme-subsystem/nvme-subsys*")
	var hits []string
	for _, s := range subs {
		b, err := os.ReadFile(filepath.Join(s, "subsysnqn"))
		if err == nil && strings.TrimSpace(string(b)) == nqn {
			hits = append(hits, s)
		}
	}
	if len(hits) == 0 {
		return "", false
	}
	if len(hits) != 1 || filepath.Base(hits[0]) == "nvme-subsys0" {
		t.Fatalf("refused: subsystems %v for %s; want exactly one, never nvme-subsys0", hits, nqn)
	}
	// The namespace sits under the subsystem (native multipath) or under its
	// one controller (/sys/class/nvme/<controller>), by the host's setting.
	ents, _ := os.ReadDir(hits[0])
	dirs := []string{hits[0]}
	for _, e := range ents {
		if kernelController.MatchString(e.Name()) {
			dirs = append(dirs, filepath.Join("/sys/class/nvme", e.Name()))
		}
	}
	set := map[string]bool{}
	for _, d := range dirs {
		names, _ := os.ReadDir(d)
		for _, e := range names {
			if kernelNamespace.MatchString(e.Name()) {
				set[e.Name()] = true
			}
		}
	}
	if len(set) != 1 {
		return "", false
	}
	for n := range set {
		return "/dev/" + n, true
	}
	return "", false
}

// kernelNQNs is the NQN of every NVMe subsystem the kernel holds now.
func kernelNQNs() []string {
	subs, _ := filepath.Glob("/sys/class/nvme-subsystem/nvme-subsys*/subsysnqn")
	var out []string
	for _, s := range subs {
		if b, err := os.ReadFile(s); err == nil {
			out = append(out, filepath.Base(filepath.Dir(s))+"="+strings.TrimSpace(string(b)))
		}
	}
	return out
}

// THE LINUX KERNEL INITIATOR AFTER THE HEADER FIX (root, gated by
// NVME_KERNEL_ROW=1): a target on loopback, on a port of this shard, with
// this run's own NQN. Root does ONLY: nvme connect to it, I/O on that one
// device (dd, O_DIRECT), and nvme disconnect -n of that NQN. The kernel
// connects and writes and reads a pattern; a raw peer then sends an ICReq
// with HeaderLength 9 to the same listener and is closed; the kernel's I/O
// continues; the kernel disconnects, CONNECTS AGAIN, and reads back both
// patterns. The NQN list before and after is logged, and must be equal.
func TestNVMeKernelInitiatorAcrossAMalformedHeader(t *testing.T) {
	if os.Getenv("NVME_KERNEL_ROW") != "1" {
		t.Skip("NVME_KERNEL_ROW=1 not set (root: nvme connect, dd, nvme disconnect -n)")
	}
	before := kernelNQNs()
	t.Logf("NQNS-BEFORE %v", before)
	nqn := fmt.Sprintf("nqn.2026-12.io.seaweedfs:kernel-row-%d", time.Now().Unix())

	lo, hi := weedtest.Span(10000, 12000)
	var ln net.Listener
	for p := lo; p < hi && ln == nil; p++ {
		if !weedtest.Claim(p) {
			continue
		}
		if l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", p)); err == nil {
			ln = l
		}
	}
	if ln == nil {
		t.Fatalf("no free port in this shard's [%d, %d)", lo, hi)
	}
	t.Cleanup(func() { _ = ln.Close() })
	rec := testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1})
	tg := nvme.NewTarget(nvme.TargetConfig{
		Listen:          ln.Addr().String(),
		ListenerFactory: func(nvme.Transport, string) (net.Listener, error) { return ln, nil },
		SubsysNQN:       nqn,
		VolumeID:        "v1",
		Provider:        testback.NewStaticProvider(rec),
	})
	addr, err := tg.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tg.Close() })
	host, port, _ := net.SplitHostPort(addr)

	connected := false
	connect := func(what string) string {
		t.Helper()
		kernelSudo(t, "nvme", "connect", "-t", "tcp", "-n", nqn, "-a", host, "-s", port)
		connected = true
		var dev string
		ctx, cancel := waits.Deadline(t, t.Context(), 30*time.Second)
		defer cancel()
		if err := waits.Poll(ctx, what+": the kernel device for "+nqn, 200*time.Millisecond, func(_ context.Context) (bool, error) {
			d, ok := kernelDevice(t, nqn)
			dev = d
			return ok, nil
		}); err != nil {
			t.Fatalf("%s: %v (NQNs now %v)", what, err, kernelNQNs())
		}
		t.Logf("%s: %s is %s", what, nqn, dev)
		return dev
	}
	disconnect := func() {
		t.Helper()
		kernelSudo(t, "nvme", "disconnect", "-n", nqn)
		connected = false
	}
	t.Cleanup(func() {
		if connected {
			_, _ = exec.Command("sudo", "-n", "nvme", "disconnect", "-n", nqn).CombinedOutput()
		}
		t.Logf("NQNS-AFTER %v", kernelNQNs())
	})
	tmp := t.TempDir()
	pattern := func(tag string) []byte { return bytes.Repeat([]byte(fmt.Sprintf("%-16s", tag)), 32*1024/16) }
	write := func(dev string, at int, data []byte) {
		t.Helper()
		f := filepath.Join(tmp, fmt.Sprintf("w-%d", at))
		if err := os.WriteFile(f, data, 0o644); err != nil {
			t.Fatal(err)
		}
		kernelSudo(t, "dd", "if="+f, "of="+dev, "bs=4096", fmt.Sprintf("seek=%d", at), fmt.Sprintf("count=%d", len(data)/4096), "oflag=direct", "conv=fsync", "status=none")
	}
	read := func(dev string, at, n int) []byte {
		t.Helper()
		return kernelSudo(t, "dd", "if="+dev, "bs=4096", fmt.Sprintf("skip=%d", at), fmt.Sprintf("count=%d", n/4096), "iflag=direct", "status=none")
	}

	dev := connect("the first connect")
	first := pattern("kernel-first")
	write(dev, 16, first)
	if got := read(dev, 16, len(first)); !bytes.Equal(got, first) {
		t.Fatalf("the kernel's first read-back differs (%d bytes)", len(got))
	}

	raw, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Write(headerOnlyPDU(0x0, 9)); err != nil {
		t.Fatal(err)
	}
	_ = raw.SetReadDeadline(time.Now().Add(10 * time.Second))
	var b [64]byte
	n, rerr := raw.Read(b[:])
	var ne net.Error
	if n > 0 || (errors.As(rerr, &ne) && ne.Timeout()) {
		t.Fatalf("an ICReq with HeaderLength 9 beside the kernel's session: answered %d bytes (%v); want it closed", n, rerr)
	}
	_ = raw.Close()

	second := pattern("kernel-second")
	write(dev, 64, second)
	if got := read(dev, 64, len(second)); !bytes.Equal(got, second) {
		t.Fatal("after the malformed header the kernel's read-back differs")
	}
	disconnect()

	dev = connect("the reconnect")
	if got := read(dev, 16, len(first)); !bytes.Equal(got, first) {
		t.Fatal("after the reconnect the first pattern differs")
	}
	if got := read(dev, 64, len(second)); !bytes.Equal(got, second) {
		t.Fatal("after the reconnect the second pattern differs")
	}
	disconnect()
	gone, cancel := waits.Deadline(t, t.Context(), 30*time.Second)
	defer cancel()
	_ = waits.Poll(gone, "the kernel releases "+nqn, 200*time.Millisecond, func(context.Context) (bool, error) {
		_, ok := kernelDevice(t, nqn)
		return !ok && fmt.Sprint(kernelNQNs()) == fmt.Sprint(before), nil
	})
	if after := kernelNQNs(); fmt.Sprint(after) != fmt.Sprint(before) {
		t.Fatalf("NQNs after %v; want as before %v", after, before)
	}
	t.Logf("NVME-KERNEL: connect, I/O, a malformed header beside it (closed), I/O, disconnect, reconnect, read-back: all served")
}
