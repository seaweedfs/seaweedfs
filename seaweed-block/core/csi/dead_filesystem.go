package csi

import (
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// DeadFilesystemPods deletes the pods on this node whose filesystem has
// stopped for an error of its disk, so that what owns them makes new ones.
//
// Such a filesystem does not come back, even when the disk does. An unplanned
// failover to another server ends so: the address that the host is connected
// to serves no more. Kubelet restarts the container on the same mount, where
// it fails again, as long as the pod exists. Only a new pod gets a new mount.
type DeadFilesystemPods struct {
	Pods     NodePods
	Logger   *log.Logger
	Interval time.Duration // between two looks; 10 s when 0

	mountinfo string             // /proc/self/mountinfo; tests replace it
	lstat     func(string) error // tests replace it
	ext4      ext4Errors
	told      map[string]bool         // pods without an owner that were logged
	deleted   map[string]podDeletions // by volume
}

// podDeletions counts the deletions for one volume, which come ever more
// rarely. A new pod does not help when it gets the dead mount again: kubelet
// keeps a mount as long as a pod on the node wants the volume, and a ReplicaSet
// makes the new pod before the last one is gone. Nor does it when the volume
// takes no writes for long, as on a full disk: a new mount works for a moment.
type podDeletions struct {
	n    int
	next time.Time // none before
	dead time.Time // when the filesystem was last seen dead
}

const (
	maxPodDeletionPause = 5 * time.Minute
	podDeletionsKept    = 10 * time.Minute // since the filesystem was last seen dead
)

// NodePod is what is needed of a pod to decide on it.
type NodePod struct {
	Namespace, Name, UID string
	// Replaced: a controller makes a new pod when this one is gone. A bare
	// pod would be lost, and kubelet makes a static pod again itself. A pod
	// that runs to its end (of a Job, a workflow) has not the restart policy
	// Always: its owner can take the deletion for a failure and end.
	Replaced bool
	Ending   bool
}

// NodePods lists the pods of this node, and deletes one unless another pod has
// its name by now.
type NodePods interface {
	List(ctx context.Context) ([]NodePod, error)
	Delete(ctx context.Context, pod NodePod) error
}

// Run looks each Interval until ctx ends.
func (d *DeadFilesystemPods) Run(ctx context.Context) {
	if d.Interval <= 0 {
		d.Interval = 10 * time.Second
	}
	ticker := time.NewTicker(d.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := d.look(ctx, time.Now()); err != nil {
				d.Logger.Printf("DeadFilesystemPods: %v", err)
			}
		}
	}
}

func (d *DeadFilesystemPods) look(ctx context.Context, now time.Time) error {
	path, lstat := d.mountinfo, d.lstat
	if path == "" {
		path = "/proc/self/mountinfo"
	}
	if lstat == nil {
		lstat = func(p string) error { _, err := os.Lstat(p); return err }
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	dead, on := podsOnDeadFilesystems(string(raw), lstat, d.ext4.stopped)
	maps.DeleteFunc(d.deleted, func(volume string, c podDeletions) bool {
		return dead[volume] == "" && now.Sub(c.dead) >= podDeletionsKept
	})
	for volume, c := range d.deleted {
		if dead[volume] != "" {
			c.dead = now
			d.deleted[volume] = c
		}
	}
	if len(on) == 0 {
		d.told = nil
		return nil
	}
	pods, err := d.Pods.List(ctx)
	if err != nil {
		return fmt.Errorf("list the pods of this node: %w", err)
	}
	if d.told == nil {
		d.told = map[string]bool{}
	}
	if d.deleted == nil {
		d.deleted = map[string]podDeletions{}
	}
	before := maps.Clone(d.deleted) // two pods can share a mount
	var errs []error
	for _, pod := range pods {
		volume, ok := on[pod.UID]
		why, last := dead[volume], before[volume]
		switch {
		case !ok || pod.Ending || now.Before(last.next):
		case !pod.Replaced:
			if !d.told[pod.UID] {
				d.told[pod.UID] = true
				d.Logger.Printf("DeadFilesystemPods: pod %s/%s: %s; no controller is sure to replace the pod: delete it, or the Job or other owner that has it, and create it again", pod.Namespace, pod.Name, why)
			}
		default:
			if err := d.Pods.Delete(ctx, pod); err != nil {
				errs = append(errs, fmt.Errorf("delete pod %s/%s: %w", pod.Namespace, pod.Name, err))
				continue
			}
			d.deleted[volume] = podDeletions{n: last.n + 1, next: now.Add(min(d.Interval<<min(last.n, 10), maxPodDeletionPause)), dead: now}
			d.Logger.Printf("DeadFilesystemPods: deleted pod %s/%s: %s", pod.Namespace, pod.Name, why)
			if last.n >= 2 {
				d.Logger.Printf("DeadFilesystemPods: that was deletion %d for this volume. Either each new pod is on this node before the last one is gone and gets the same mount: scale what owns it to 0 and back. Or the volume stops again on each new mount: look at the disks of its replicas", last.n+1)
			}
		}
	}
	return errors.Join(errs...)
}

// podsOnDeadFilesystems returns, per volume of this driver, why its filesystem
// is dead, and per pod UID the volume with a dead one that it has mounted.
// Kubelet mounts a volume at plugins/kubernetes.io/csi/<driver>/<hash>/globalmount
// and binds that to pods/<uid>/volumes/kubernetes.io~csi/<pv>/mount. The first
// path names the volume: each mount of it on this node has the same.
func podsOnDeadFilesystems(mountinfo string, lstat func(string) error, diskSays func(device, filesystem string) string) (dead, on map[string]string) {
	const podVolume = "/volumes/kubernetes.io~csi/"
	type mount struct{ device, point string }
	var mounts []mount
	dead, on = map[string]string{}, map[string]string{}
	deadAt := map[string]string{} // the volume, by device number
	for _, line := range strings.Split(mountinfo, "\n") {
		f := strings.Fields(line)
		sep := slices.Index(f, "-")
		if sep < 6 || len(f) < sep+4 {
			continue
		}
		m := mount{device: f[2], point: unescapeMountinfo(f[4])}
		mounts = append(mounts, m)
		if !strings.Contains(m.point, "/plugins/kubernetes.io/csi/"+DriverName+"/") {
			continue
		}
		why := deadFilesystem(m.point, strings.Split(f[5], ","), strings.Split(f[sep+3], ","), lstat)
		if says := diskSays(m.device, f[sep+1]); why == "" {
			why = says
		}
		if why != "" {
			dead[m.point] = why
			deadAt[m.device] = m.point
		}
	}
	for _, m := range mounts {
		before, _, ok := strings.Cut(m.point, podVolume)
		if ok && deadAt[m.device] != "" {
			on[before[strings.LastIndex(before, "/")+1:]] = deadAt[m.device]
		}
	}
	return dead, on
}

// deadFilesystem says why the filesystem mounted at point has stopped for
// good, or "". XFS shuts down: its root answers no lstat. ext4 goes read-only,
// the filesystem and not the mount: a mount that was asked to be read-only has
// both. Newer kernels leave it writable and say emergency_ro, or shutdown; those
// in between say neither, see ext4Errors.
func deadFilesystem(point string, mountOptions, superOptions []string, lstat func(string) error) string {
	if err := lstat(point); errors.Is(err, syscall.EIO) {
		return "its filesystem has shut down after an error of the disk"
	}
	if slices.Contains(superOptions, "emergency_ro") || slices.Contains(superOptions, "shutdown") ||
		slices.Contains(superOptions, "ro") && slices.Contains(mountOptions, "rw") {
		return "its filesystem went read-only after an error of the disk"
	}
	return ""
}

// ext4Errors finds an ext4 that refuses each write since its journal aborted
// while its mount still says rw and nothing else. The kernel of Rocky Linux 9.7
// has such an ext4. Each refused write counts as an error in /sys/fs/ext4.
type ext4Errors struct {
	sysfs string // /sys; tests replace it
	first map[string]ext4Seen
}

// ext4Seen is a filesystem when it was first seen: its directory in sysfs,
// which another mount of the same disk does not have, and its errors by then.
// The superblock keeps those of the mounts before.
type ext4Seen struct {
	dir    os.FileInfo
	errors uint64
}

// stopped says why a filesystem is dead that is mounted from the disk with this
// number, as 8:16, or "". A disk that is gone does not come back under a mount:
// the kernel takes an NVMe disk away when it gives up to connect again. An ext4
// is dead too when it refused a write since it was first seen. Of others nothing
// is known: some have a number that is not the disk's.
func (e *ext4Errors) stopped(device, filesystem string) string {
	if filesystem != "ext4" && filesystem != "xfs" {
		return ""
	}
	sysfs := e.sysfs
	if sysfs == "" {
		sysfs = "/sys"
	}
	// The mount can name the disk by another path, the directory has the kernel's name.
	disk, err := os.Readlink(filepath.Join(sysfs, "dev/block", device))
	if _, dirErr := os.Stat(filepath.Join(sysfs, "dev/block")); errors.Is(err, os.ErrNotExist) && dirErr == nil {
		return "its disk is gone"
	}
	if err != nil || filesystem != "ext4" {
		return ""
	}
	dir := filepath.Join(sysfs, "fs/ext4", filepath.Base(disk))
	read := func(name string) string {
		raw, _ := os.ReadFile(filepath.Join(dir, name))
		return strings.TrimSpace(string(raw))
	}
	info, err := os.Stat(dir)
	count, countErr := strconv.ParseUint(read("errors_count"), 10, 64)
	if err != nil || countErr != nil {
		return ""
	}
	first, ok := e.first[device]
	if !ok || !os.SameFile(first.dir, info) {
		if e.first == nil {
			e.first = map[string]ext4Seen{}
		}
		e.first[device] = ext4Seen{dir: info, errors: count}
		return ""
	}
	// 8 is the kernel's EXT4_ERR_EROFS: an operation failed on a read-only filesystem.
	if count > first.errors &&
		(read("last_error_func") == "ext4_journal_check_start" || read("last_error_errcode") == "8") {
		return "its filesystem takes no more writes after an error of the disk"
	}
	return ""
}
