//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// rightFiles lists the records of a right, whole or half written, below dir.
func rightFiles(t *testing.T, dir string) (found []string) {
	t.Helper()
	for _, name := range filesBelow(t, dir) {
		if strings.HasPrefix(filepath.Base(name), "attach-right") {
			found = append(found, name)
		}
	}
	return found
}

// --disk-root and --attach-rights together: the record of the right lies on the
// data disk, the disk's check takes it at the next start, and without the disk
// there is neither a store nor a right.
func TestBlock12Disk_TheRightLiesOnTheDisk(t *testing.T) {
	d := newDataDisk(t)
	p := newAttachProc(t)
	a := p.own()
	args := append(append(p.args("s1", d.root(), a, d.flags(t, p.h.volume)...), p.attachFlag(t)...), scheduleOff...)

	v := p.up(t, "disk-right-first", a, args)
	if found := rightFiles(t, d.at); len(found) != 0 {
		t.Errorf("records of a right before any attach: %v", found)
	}
	first := p.mustAttach(t, a, "none", "vm-a")
	c, tag := first.mustDial(t, a), block("answered-write!!")
	c.write(t, 3, tag)
	c.flush(t)
	c.close()

	found := rightFiles(t, d.at)
	if len(found) != 1 || filepath.Base(found[0]) != "attach-right" {
		t.Fatalf("records of the right on the data disk: %v; want one, attach-right", found)
	}
	record := filepath.Join(d.at, found[0])
	var file, disk unix.Stat_t
	if err := unix.Stat(record, &file); err != nil {
		t.Fatal(err)
	}
	if err := unix.Stat(d.at, &disk); err != nil {
		t.Fatal(err)
	}
	if file.Dev != disk.Dev || file.Mode&0o777 != 0o600 {
		t.Errorf("the record has device %d and mode %04o; want the data disk's %d and 0600", file.Dev, file.Mode&0o777, disk.Dev)
	}

	// A kill, and a start that checks everything in the volume's directory.
	v.kill(t)
	v = p.up(t, "disk-right-again", a, args)
	p.mustShow(t, a, first.Right, "ended")
	first.mustRefuse(t, a, "the host of before the kill")
	second := p.mustAttach(t, a, first.Right, "vm-b")
	if second.Right == first.Right {
		t.Errorf("the right after the start is %q again", second.Right)
	}
	first.mustRefuse(t, a, "the first host, after the second attach")
	c = second.mustDial(t, a)
	if !bytes.Equal(c.read(t, 3, 4096), tag) {
		t.Error("the answered write does not read back after the kill")
	}
	c.close()
	v.term(t, 30*time.Second)
	kept, err := os.ReadFile(record)
	if err != nil {
		t.Fatal(err)
	}

	// The disk is away.
	before := p.recordBytes(t)
	d.unmount(t)
	v = p.h.start(t, "disk-right-away", p.h.volume, args...)
	p.logs = append(p.logs, v)
	p.requireRefusedUntouched(t, d, v, a.nvme, before)

	// It is back, and the refused start changed nothing on it.
	d.mount(t)
	if now, err := os.ReadFile(record); err != nil || !bytes.Equal(now, kept) {
		t.Errorf("the record of the right changed while the disk was away (%v)", err)
	}
	p.up(t, "disk-right-back", a, args)
	p.mustShow(t, a, second.Right, "ended")
	third := p.mustAttach(t, a, second.Right, "vm-c")
	c = third.mustDial(t, a)
	defer c.close()
	if !bytes.Equal(c.read(t, 3, 4096), tag) {
		t.Error("the answered write does not read back after the disk came back")
	}
	p.requireNoNames(t, a.status)
}
