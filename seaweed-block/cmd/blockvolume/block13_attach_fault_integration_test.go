//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// A RIGHT ENDS WITH THE POWER AND WITH THE DISK. A host was answered for
// writes that may be gone. It must boot again: neither its login nor its flush
// may be taken as if nothing had happened.

// localBlock reads block lba from a copy of the volume's local store, as a
// start would recover it. No process runs on the store.
func localBlock(t *testing.T, volumeDir string, lba uint32) []byte {
	t.Helper()
	probe := filepath.Join(t.TempDir(), "probe")
	copyTree(t, volumeDir, probe)
	ws, err := storage.OpenWALStore(filepath.Join(probe, "n1.bin"))
	if err != nil {
		t.Fatalf("open a copy of the local store: %v", err)
	}
	defer ws.Close()
	if _, err := ws.Recover(); err != nil {
		t.Fatalf("recover a copy of the local store: %v", err)
	}
	b, err := ws.Read(lba)
	if err != nil {
		t.Fatalf("read block %d of a copy of the local store: %v", lba, err)
	}
	return b
}

// flushAs logs in as h and flushes: what the kernel of a VM that goes on after
// the loss does. It must not even get in.
func (h attachHost) flushAs(t *testing.T, a bvAddrs, when string) {
	t.Helper()
	h.mustRefuse(t, a, "the host of before, "+when)
	if c, err := h.dial(t, a); err == nil {
		defer c.close()
		if err := c.tryFlush(); err == nil {
			t.Errorf("%s the host of before got a good answer to its flush", when)
		}
	}
}

// The host has its answers and no flush yet when the server loses power
// (the replay harness of TestPowerLossReplayNamedVolume). First the harness has
// to show that the write that was not synced is gone, and only that one.
func TestPowerLossReplayNamedVolume_TheRightEndsWithThePower(t *testing.T) {
	root, cutTool := os.Getenv("SWBLOCK_REPLAY_ROOT"), os.Getenv("SWBLOCK_REPLAY_CUT")
	if root == "" && cutTool == "" {
		t.Skip("requires the isolated dm-log-writes replay harness")
	}
	if root == "" || cutTool == "" {
		t.Fatalf("SWBLOCK_REPLAY_ROOT=%q and SWBLOCK_REPLAY_CUT=%q must be set together", root, cutTool)
	}
	p := newAttachProc(t)
	if d := os.Getenv("SWBLOCK_REPLAY_LOGS"); d != "" {
		t.Cleanup(func() { copyLogs(t, p.h.dir, d) })
	}
	a, base := p.own(), filepath.Join(root, "named-right")
	if err := os.Mkdir(base, 0o700); err != nil {
		t.Fatal(err)
	}
	args := append(p.args("s1", base, a, p.attachFlag(t)...), scheduleOff...)
	v := p.up(t, "right-before-the-cut", a, args)
	h := p.mustAttach(t, a, "none", "vm-a")
	c := h.mustDial(t, a)
	synced, answered := block("flushed-and-kept"), block("answered-not-syn")
	c.write(t, 3, synced)
	c.flush(t)
	c.write(t, 4, answered) // it returns with the answer

	if err := v.proc.Signal(syscall.SIGSTOP); err != nil {
		t.Fatalf("freeze the volume: %v", err)
	}
	runReplayCut(t, cutTool, "mark")
	v.kill(t)
	c.close()
	volumeDir := filepath.Join(base, p.id.String())
	if !bytes.Equal(localBlock(t, volumeDir, 4), answered) {
		t.Fatal("the control: without the power cut the answered write is not in the local store")
	}
	runReplayCut(t, cutTool, "replay")
	if !bytes.Equal(localBlock(t, volumeDir, 3), synced) {
		t.Fatal("the harness: the write that was flushed is gone")
	}
	if bytes.Equal(localBlock(t, volumeDir, 4), answered) {
		t.Fatal("the harness: the write that was not synced is still there, so this run shows nothing about a power cut")
	}

	p.up(t, "right-after-the-cut", a, args)
	h.flushAs(t, a, "after the power cut and before any new attach,")
	if h.Right == "none" {
		t.FailNow() // no attach call: what follows would only repeat it
	}
	p.mustShow(t, a, h.Right, "ended")
	again := p.mustAttach(t, a, h.Right, "vm-a")
	if again.Right == h.Right || again.HostNQN == h.HostNQN {
		t.Errorf("the attach after the power cut gives right %q again, or the name of before", again.Right)
	}
	h.mustRefuse(t, a, "the login of before, after the new attach")
	c = again.mustDial(t, a)
	defer c.close()
	if !bytes.Equal(c.read(t, 3, 4096), synced) {
		t.Error("the flushed write does not read back after the power cut")
	}
	if bytes.Equal(c.read(t, 4, 4096), answered) {
		t.Error("the write that the disk lost reads back")
	}
	p.requireNoNames(t, a.status)
}

// The disk fails while vm-a is connected. Its right has ended: no login and
// no attach, for nobody, as long as this process lives.
func TestBlock13Attach_ADiskFaultEndsTheRight(t *testing.T) {
	d := newDataDisk(t)
	fail, _ := d.throughMapping(t)
	p := newAttachProc(t)
	a := p.own()
	args := append(append(p.args("s1", d.root(), a, d.flags(t, p.h.volume)...), p.attachFlag(t)...), scheduleOff...)
	v := p.up(t, "right-disk-fault", a, args)
	h := p.mustAttach(t, a, "none", "vm-a")
	c := h.mustDial(t, a)
	defer c.close()
	c.write(t, 3, block("before-the-fault"))
	c.flush(t)
	fail()
	if err := errors.Join(c.tryWrite(4, block("after-the-fault!")), c.tryFlush()); err == nil {
		t.Fatal("the control: a write and a flush on the failed disk were answered as good")
	} else {
		t.Logf("the answer to vm-a: %v", err)
	}
	select {
	case <-v.done:
		t.Fatalf("the process ended by itself (%v): this test is about one that lives; its log ends:\n%s", v.err, v.tail(30))
	default:
	}

	p.mustShow(t, a, h.Right, "faulted") // first: an attach would change it
	h.flushAs(t, a, "after the disk's fault,")
	for _, label := range []string{"vm-b", "vm-a"} {
		r := p.attach(t, a, h.Right, label)
		if r.Code != "volume_faulted" || r.HostNQN != "" {
			t.Errorf("attach for %s after the disk's fault: %d %s; want volume_faulted", label, r.status, r.Code)
		}
	}
	p.mustShow(t, a, h.Right, "faulted")
	if n := strings.Count(strings.Join(p.texts, "\n"), h.HostNQN); n != 0 {
		t.Errorf("an answer names the host of the right %d times", n)
	}
}
