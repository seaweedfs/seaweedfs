package main

import (
	"errors"
	"flag"
	"fmt"
	"io"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/ops"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

const walEnrollUsage = `usage: sw-block ops wal-enroll --path FILE --fault-marker-dir DIR --volume-id ID [--volume-lock-dir DIR] --after-fresh-boot
  Enrolls an existing store in the descriptor intent cell, with the volume
  stopped, so that a later WAL fault cannot select a descriptor slot whose
  write was never made durable. A store created before the intent cell opens
  as before until it is enrolled. Enrollment is offline and one-way: an
  enrolled store is no longer opened by a binary from before the intent cell.

  Precondition: reboot the host, do not start the volume, enroll, then start
  it. Nothing may open the store in this boot before the enrollment. The
  store cannot prove that, so --after-fresh-boot states it; without the flag
  the enrollment refuses ("fresh boot required:"). What the store can see is
  checked: a dirty mark of this boot refuses ("reboot first:").
  Use the same --fault-marker-dir, --volume-lock-dir and --volume-id as the
  volume's blockvolume: the host volume lock is held through the enrollment.

  A live holder of the volume or of the store file refuses it ("held:"); a
  store the enrollment cannot take (a WAL fault, a half-done upgrade, foreign
  bytes in the cell page, fenced slots without a valid cell) is refused
  before any write and unchanged ("refused:"); an enrolled store needs
  nothing ("already enrolled:"). A failure after the enrollment's first
  write may leave the store partly enrolled ("outcome uncertain:", exit 3):
  do not start the volume; reboot the host, then run the enrollment again
  with --after-fresh-boot, which completes it.
`

// walEnrollExitUncertain: the enrollment failed after its first write.
const walEnrollExitUncertain = 3

// runOpsWALEnroll: the offline enrollment of an existing store.
func runOpsWALEnroll(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("sw-block ops wal-enroll", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() { fmt.Fprint(stderr, walEnrollUsage) }
	path := fs.String("path", "", "the volume's store file")
	markerDir := fs.String("fault-marker-dir", "", "the fault marker directory the volume's blockvolume uses")
	lockDir := fs.String("volume-lock-dir", "", "the host volume lock directory (default "+durable.HostVolumeLockDir+", blockvolume's); locked while the enrollment runs")
	volumeID := fs.String("volume-id", "", "the volume's ID: names its host volume lock")
	afterFreshBoot := fs.Bool("after-fresh-boot", false, "states that the host was rebooted and nothing has opened the store in this boot")
	if err := fs.Parse(args); err != nil {
		return ops.VolumeStatusExitInvalid
	}
	if *path == "" || *markerDir == "" || *volumeID == "" || fs.NArg() != 0 {
		fmt.Fprint(stderr, walEnrollUsage)
		return ops.VolumeStatusExitInvalid
	}
	release, err := lockVolumeOnHostForClear(walClearLockDir(*lockDir), *volumeID)
	if errors.Is(err, storage.ErrWALStoreLocked) {
		fmt.Fprintf(stdout, "held: a live process on this host holds the volume of %s; stop it, then enroll\n", *path)
		return ops.VolumeStatusExitUnhealthy
	}
	if err != nil {
		fmt.Fprintf(stderr, "enroll failed: %v\n", err)
		return ops.VolumeStatusExitUnhealthy
	}
	defer release()
	dirty, err := storage.DirtyMarkOfThisBoot(*markerDir, *path)
	if err != nil {
		fmt.Fprintf(stdout, "refused: %s was not enrolled and is unchanged: %v\n", *path, err)
		return ops.VolumeStatusExitUnhealthy
	}
	if dirty {
		fmt.Fprintf(stdout, "reboot first: %s was written in this boot (its dirty mark is this boot's); reboot the host, do not start the volume, then enroll\n", *path)
		return ops.VolumeStatusExitUnhealthy
	}
	if !*afterFreshBoot {
		fmt.Fprintf(stdout, "fresh boot required: %s is enrolled only right after a host boot: reboot the host, do not start the volume, run the enrollment with --after-fresh-boot, then start the volume\n", *path)
		return ops.VolumeStatusExitUnhealthy
	}
	switch err := storage.EnrollIntentCell(*markerDir, *path); {
	case err == nil:
		fmt.Fprintf(stdout, "enrolled: %s is protected by the descriptor intent cell; start blockvolume as before\n", *path)
		return ops.VolumeStatusExitOK
	case errors.Is(err, storage.ErrAlreadyEnrolled):
		fmt.Fprintf(stdout, "already enrolled: %s needs no enrollment\n", *path)
		return ops.VolumeStatusExitOK
	case errors.Is(err, storage.ErrWALStoreLocked):
		fmt.Fprintf(stdout, "held: a live process on this host holds %s; stop it, then enroll\n", *path)
		return ops.VolumeStatusExitUnhealthy
	case errors.Is(err, storage.ErrEnrollOutcomeUncertain):
		fmt.Fprintf(stdout, "outcome uncertain: %s may be partly enrolled (%v); do not start the volume; reboot the host, then run the enrollment again with --after-fresh-boot\n", *path, err)
		return walEnrollExitUncertain
	default:
		fmt.Fprintf(stdout, "refused: %s was not enrolled and is unchanged: %v\n", *path, err)
		return ops.VolumeStatusExitUnhealthy
	}
}
