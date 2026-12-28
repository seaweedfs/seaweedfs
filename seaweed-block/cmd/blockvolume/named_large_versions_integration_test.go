//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// largeVersions is a named volume of 257 GiB that the v1.2.0 program wrote
// (its first and its last block), checkpointed and detached.
type largeVersions struct {
	*namedProc
	old     string // the v1.2.0 program
	lastLBA uint64
	a       bvAddrs
	starts  int
	want    map[uint64][]byte
}

// newLargeVersions needs SWBLOCK_V120_BLOCKVOLUME (the blockvolume program of
// v1.2.0) and a disk with 257 GiB free; the files on it are sparse.
func newLargeVersions(t *testing.T) (*largeVersions, *faultFiler) {
	t.Helper()
	old := os.Getenv("SWBLOCK_V120_BLOCKVOLUME")
	if old == "" {
		t.Skip("set SWBLOCK_V120_BLOCKVOLUME to the blockvolume program of v1.2.0")
	}
	const size = uint64(257) << 30
	p, f := newNamedProcWithFaultsOf(t, true)
	v := &largeVersions{namedProc: p, old: old, lastLBA: size/4096 - 1, a: p.own(), want: map[uint64][]byte{}}
	d := v.run(t, old, "s1", p.base)
	c := p.serve(t, d, v.a.nvme)
	v.write(t, c, 0, "first-block-of-1.2.0")
	v.write(t, c, v.lastLBA, "last-block-of-1.2.0")
	c.close()
	v.detach(t, d)
	return v, f
}

// run starts binary as host server over root, at the version v.at names.
func (v *largeVersions) run(t *testing.T, binary, server, root string) *daemon {
	t.Helper()
	v.starts++
	return v.h.start(t, fmt.Sprintf("large-%d-%s", v.starts, server), binary, v.args(server, root, v.a, scheduleOff...)...)
}

func (v *largeVersions) root(t *testing.T, name string) string {
	t.Helper()
	d := filepath.Join(v.h.dir, name)
	if err := os.MkdirAll(d, 0o700); err != nil {
		t.Fatal(err)
	}
	return d
}

func (v *largeVersions) write(t *testing.T, c *nvmeInitiator, lba uint64, text string) {
	t.Helper()
	b := bytes.Repeat([]byte(text+"|"), 4096/len(text)+1)[:4096]
	c.write(t, lba, b)
	c.flush(t)
	v.want[lba] = b
}

// serves: the process serves and every block written so far reads back; it
// returns its connection.
func (v *largeVersions) serves(t *testing.T, d *daemon, what string) *nvmeInitiator {
	t.Helper()
	c := v.serve(t, d, v.a.nvme)
	for lba, want := range v.want {
		if got := c.read(t, lba, 4096); !bytes.Equal(got, want) {
			t.Fatalf("%s: block %d reads %q...; want %q...", what, lba, got[:24], want[:24])
		}
	}
	return c
}

// detach seals the volume through its process and moves v.at to the version
// the record then has.
func (v *largeVersions) detach(t *testing.T, d *daemon) {
	t.Helper()
	out, errOut, code := v.env.h.run(t, "ops", "chunk", "detach", "--plain", "--volume", "n1", "--named-volume", "n1", "--at", startIncarnation(t, d),
		"--chunk-filer", v.env.cluster.filerGRPC, "--chunk-path", v.env.chunkPath, "--status-addr", v.a.status, "--timeout", "120s")
	if code != 0 {
		t.Fatalf("the detach: exit %d: %s %s", code, out, errOut)
	}
	exited(t, d, 60*time.Second, "the detached volume's process")
	rec := v.record(t)
	if rec.State != layout.StateDetached || rec.Position == 0 {
		t.Fatalf("after the detach the record is %s at position %d; want detached with a position", layout.StateName(rec.State), rec.Position)
	}
	v.at = fmt.Sprintf("%s,%d", v.id, rec.Gen)
}

// A volume above 256 GiB that v1.2.0 detached and then refused on an empty
// disk opens there with this version and the same command. v1.2.0 then opens
// it again on that disk, which it did not do itself.
func TestNamedLargeVolumeRefusedByV120OpensAndGoesBack(t *testing.T) {
	v, _ := newLargeVersions(t)
	root, record := v.root(t, "target"), v.recordBytes(t)

	refused := v.run(t, v.old, "s2", root)
	if code := exited(t, refused, 120*time.Second, "v1.2.0 on an empty disk"); code == 0 || !strings.Contains(refused.tail(40), "above 256 GiB") {
		t.Fatalf("setup: v1.2.0 on an empty disk ended with %d; want its refusal above 256 GiB; its log ends:\n%s", code, refused.tail(40))
	}
	if !bytes.Equal(record, v.recordBytes(t)) {
		t.Fatal("setup: v1.2.0 changed the record it refused")
	}

	d := v.run(t, v.h.volume, "s2", root)
	c := v.serves(t, d, "this version on the disk that v1.2.0 refused")
	v.write(t, c, v.lastLBA-1, "written-by-this-version")
	c.close()
	d.term(t, 120*time.Second)

	d = v.run(t, v.old, "s2", root)
	c = v.serves(t, d, "v1.2.0 on the disk that this version opened")
	v.write(t, c, 1, "written-by-1.2.0-again")
	c.close()
	d.term(t, 120*time.Second)

	d = v.run(t, v.h.volume, "s2", root)
	v.serves(t, d, "this version once more on the same disk").close()
	d.term(t, 120*time.Second)
}

// This version brings an empty disk to the record's position and is killed
// before its claim reaches the store: v1.2.0 opens the volume on that disk.
func TestNamedLargeVolumeKilledBeforeItsClaimOpensWithV120(t *testing.T) {
	v, f := newLargeVersions(t)
	root, record := v.root(t, "target"), v.recordBytes(t)
	f.arm(faultHoldLate)
	d := v.run(t, v.h.volume, "s2", root)
	poll(t, 90*time.Second, "this version never sent its claim", func() bool {
		select {
		case <-d.done:
			t.Fatalf("this version ended before its claim (%v); its log ends:\n%s", d.err, d.tail(40))
		default:
		}
		return len(f.heldRequests()) == 1
	})
	if line := d.line("seed frontier"); !strings.Contains(line, "err=<nil>") {
		t.Fatalf("the claim was sent and the log has no good seed: %q", line)
	}
	d.kill(t)
	f.arm() // the held claim is never applied
	if !bytes.Equal(record, v.recordBytes(t)) {
		t.Fatal("the claim that was held changed the record")
	}
	d = v.run(t, v.old, "s2", root)
	c := v.serves(t, d, "v1.2.0 on the disk that this version prepared")
	if d.has("seed frontier") {
		t.Fatalf("v1.2.0 brought the copy to the position again: %s", d.line("seed frontier"))
	}
	v.write(t, c, 1, "written-by-1.2.0-again")
	c.close()
	d.term(t, 120*time.Second)
}
