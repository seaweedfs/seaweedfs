package durable_test

// The whole way with a Linux host: the kernel connects over NVMe/TCP, a file is
// deleted, fstrim runs, and the local disk has its room back. Root, the nvme-tcp
// module and a machine to spare: SWBLOCK_SPACEBACK_KERNEL=1.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable/testutil"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

func sbNeedKernel(t *testing.T) {
	t.Helper()
	if os.Getenv("SWBLOCK_SPACEBACK_KERNEL") != "1" {
		t.Skip("needs root and the nvme-tcp module: SWBLOCK_SPACEBACK_KERNEL=1")
	}
}

func TestSpaceBackKernel_FstrimFreesTheLocalDisk(t *testing.T) {
	sbNeedKernel(t)
	for _, fs := range []string{"ext4", "xfs"} {
		t.Run(fs, func(t *testing.T) { sbKernelTrim(t, fs) })
	}
}

// A host cuts a long discard at the limit. A kernel that does not cut at chunks
// loses a chunk at each cut when the discard starts inside one. This measures
// how many whole chunks come back; that no other byte changes is checked.
func TestSpaceBackKernel_ATrimThatStartsInsideAChunk(t *testing.T) {
	sbNeedKernel(t)
	const chunk, size, length = 4 << 20, 320 << 20, 256 << 20
	for _, start := range []int{0, 4096, 1 << 20, 3 << 20} {
		t.Run(fmt.Sprintf("start %d", start), func(t *testing.T) {
			v, root, dev := sbKernelDisk(t)
			want := bytes.Repeat([]byte{0xA5}, size)
			f, err := os.OpenFile(dev, os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = f.Write(want); err == nil {
				err = f.Sync()
			}
			if err := errors.Join(err, f.Close()); err != nil {
				t.Fatal(err)
			}
			v.landed()
			full := sbStoreBytes(t, root)
			sbRun(t, "blkdiscard", "-o", strconv.Itoa(start), "-l", strconv.Itoa(length), dev)
			v.landed()
			back := full - sbStoreBytes(t, root)
			whole := (start+length)/chunk - (start+chunk-1)/chunk
			t.Logf("start %d: %d MiB came back, %.1f of %d whole chunks", start, back>>20, float64(back)/chunk, whole)
			// one chunk may be lost at each cut, and the volume's log takes a little
			if least := whole - length/frontend.DiscardLimit - 1; back < int64(least*chunk) {
				t.Errorf("%d bytes came back, want at least %d chunks", back, least)
			}
			for at := 0; at < size; at += 4096 {
				got := v.mustRead(uint32(at/4096), 1)
				inside := at/chunk*chunk >= start && (at/chunk+1)*chunk <= start+length
				if !bytes.Equal(got, want[at:at+4096]) && (!inside || !bytes.Equal(got, make([]byte, 4096))) {
					t.Fatalf("byte %d: neither the old content nor zeros of a whole chunk", at)
				}
			}
		})
	}
}

func sbRun(t *testing.T, name string, arg ...string) string {
	t.Helper()
	out, err := exec.Command(name, arg...).CombinedOutput()
	if err != nil {
		t.Fatalf("%s %v: %v: %s", name, arg, err, out)
	}
	return strings.TrimSpace(string(out))
}

// sbKernelDisk is a new 512 MiB volume with 4 MiB chunks, its directory, and
// its disk on this host. The end of the test disconnects it.
func sbKernelDisk(t *testing.T) (v *sbVolume, root, dev string) {
	t.Helper()
	const chunkBlocks, blocks = 1024, 512 << 20 / 4096
	const nqn = "nqn.2026-12.example.space-back:subsys"
	root = t.TempDir()
	v = sbOpen(t, testutil.NewLayoutFixture(t, "v1", blocks, chunkBlocks), root, v1View(), blocks, chunkBlocks)
	ln := waits.Listen(t)
	tg := nvme.NewTarget(nvme.TargetConfig{
		ListenerFactory: func(nvme.Transport, string) (net.Listener, error) { return ln, nil },
		SubsysNQN:       nqn, VolumeID: "v1", Provider: v.p,
		Handler: nvme.HandlerConfig{BlockSize: 4096, VolumeSize: blocks * 4096},
	})
	addr, err := tg.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tg.Close() })

	disks := func() []string { d, _ := filepath.Glob("/sys/block/nvme*n*"); return d }
	before := disks()
	_, port, _ := net.SplitHostPort(addr)
	ctl, err := os.OpenFile("/dev/nvme-fabrics", os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer ctl.Close()
	if _, err := fmt.Fprintf(ctl, "transport=tcp,traddr=127.0.0.1,trsvcid=%s,nqn=%s,hostnqn=nqn.2026-12.example.host:1,hostid=5b1d6f0a-3c52-4e0e-9a63-7d1f0c2b8e41", port, nqn); err != nil {
		t.Fatalf("connect: %v", err)
	}
	answer := make([]byte, 128)
	n, err := ctl.Read(answer)
	if err != nil && err != io.EOF {
		t.Fatal(err)
	}
	instance, _, _ := strings.Cut(strings.TrimPrefix(string(answer[:n]), "instance="), ",")
	t.Cleanup(func() { // the kernel lets go before the target closes
		if err := os.WriteFile("/sys/class/nvme/nvme"+instance+"/delete_controller", []byte("1"), 0o200); err != nil {
			t.Error(err)
		}
	})
	var sys string
	ctx, cancel := waits.Deadline(t, t.Context(), 20*time.Second)
	defer cancel()
	if err := waits.Poll(ctx, "the disk of the new connection", 50*time.Millisecond, func(context.Context) (bool, error) {
		for _, d := range disks() {
			if !slices.Contains(before, d) && fileInt(d+"/size") == blocks*8 && fileInt(d+"/hidden") == 0 {
				sys = d
			}
		}
		return sys != "", nil
	}); err != nil {
		t.Fatal(err)
	}
	dev = "/dev/" + filepath.Base(sys)
	if max, unit := fileInt(sys+"/queue/discard_max_hw_bytes"), fileInt(sys+"/queue/discard_granularity"); max != frontend.DiscardLimit || unit != 4096 && unit != chunkBlocks*4096 {
		t.Errorf("the kernel reads a limit of %d and a unit of %d bytes, want %d and the chunk, or the block of an older kernel", max, unit, frontend.DiscardLimit)
	} else {
		t.Logf("the kernel cuts discards at %d bytes, unit %d", max, unit) // 6.8 and 6.12 do not read the unit that the target names
	}
	return v, root, dev
}

func sbKernelTrim(t *testing.T, fs string) {
	v, root, dev := sbKernelDisk(t)
	run := func(name string, arg ...string) string { t.Helper(); return sbRun(t, name, arg...) }
	run("mkfs."+fs, map[string]string{"ext4": "-F", "xfs": "-f"}[fs], dev) // itself a discard of the whole disk
	mnt := t.TempDir()
	run("mount", dev, mnt)
	mounted := true
	defer func() {
		if mounted {
			_ = exec.Command("umount", mnt).Run()
		}
	}()
	file := func(name string, seed byte, size int) [32]byte {
		b := bytes.Repeat([]byte{seed, 1, 2, 3, 5, 7, 11}, size/7+1)[:size]
		if err := os.WriteFile(filepath.Join(mnt, name), b, 0o600); err != nil {
			t.Fatal(err)
		}
		return sha256.Sum256(b)
	}
	kept := file("kept", 9, 9<<20)
	file("deleted", 8, 96<<20)
	run("sync")
	v.landed()
	full, zeroBefore := sbStoreBytes(t, root), v.zeroChunks()
	if err := os.Remove(filepath.Join(mnt, "deleted")); err != nil {
		t.Fatal(err)
	}
	run("sync")
	t.Log(run("fstrim", "-v", mnt))
	run("umount", mnt) // XFS: fstrim returns while its discards still run, the unmount waits for them
	mounted = false
	v.landed()
	freed := full - sbStoreBytes(t, root)
	t.Logf("%s: the local files hold %d bytes, fstrim gave back %d; %d more chunks of 4 MiB are zero", fs, full, freed, v.zeroChunks()-zeroBefore)
	if freed < 64<<20 { // whole chunks of a file that may lie in several pieces
		t.Errorf("fstrim after the delete of 96 MiB freed %d bytes of the local disk", freed)
	}
	run("blockdev", "--flushbufs", dev)
	run("mount", dev, mnt)
	mounted = true
	got, err := os.ReadFile(filepath.Join(mnt, "kept"))
	if err != nil || sha256.Sum256(got) != kept {
		t.Errorf("the file that was not deleted changed (%v)", err)
	}
	run("umount", mnt)
	mounted = false
	run(map[string]string{"ext4": "e2fsck", "xfs": "xfs_repair"}[fs], map[string]string{"ext4": "-fn", "xfs": "-n"}[fs], dev)
}

// landed waits until every write so far is out of the log and in its place in
// the volume file: only then do the local files show what a trim gave back.
func (v *sbVolume) landed() {
	v.t.Helper()
	v.checkpoint()
	s := v.s.(interface{ CheckpointLSN() uint64 })
	at := v.position()
	ctx, cancel := waits.Deadline(v.t, v.t.Context(), time.Minute)
	defer cancel()
	if err := waits.Poll(ctx, "the last write in its place", 20*time.Millisecond, func(context.Context) (bool, error) {
		return s.CheckpointLSN() >= at, nil
	}); err != nil {
		v.t.Fatalf("%v: in place up to %d, want %d", err, s.CheckpointLSN(), at)
	}
}

// zeroChunks counts the chunks that a guest reads as zeros.
func (v *sbVolume) zeroChunks() (n int) {
	v.t.Helper()
	zero := make([]byte, 128*4096)
	for c := uint32(0); c < v.s.NumBlocks(); c += v.chunkBlocks {
		empty := true
		for b := uint32(0); empty && b < v.chunkBlocks; b += 128 {
			empty = bytes.Equal(v.mustRead(c+b, 128), zero)
		}
		if empty {
			n++
		}
	}
	return n
}

func fileInt(p string) int64 {
	b, err := os.ReadFile(p)
	if err != nil {
		return -1
	}
	n, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
	if err != nil {
		return -1
	}
	return n
}

func init() {
	holesWork = func(t *testing.T, dir string) {
		t.Helper()
		f, err := os.Create(filepath.Join(dir, "hole"))
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if _, err := f.Write(make([]byte, 8192)); err != nil {
			t.Fatal(err)
		}
		if err := unix.Fallocate(int(f.Fd()), unix.FALLOC_FL_PUNCH_HOLE|unix.FALLOC_FL_KEEP_SIZE, 0, 4096); err != nil {
			t.Fatalf("setup: no holes on the file system of %s: %v", dir, err)
		}
	}
}

// sbStoreBytes is the room that the volume's local files take.
func sbStoreBytes(t *testing.T, root string) (n int64) {
	t.Helper()
	err := filepath.Walk(root, func(p string, i os.FileInfo, err error) error {
		var st unix.Stat_t
		if err == nil && i.Mode().IsRegular() {
			err = unix.Stat(p, &st)
			n += st.Blocks * 512
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return n
}
