package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/ops"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

const walClearFaultUsage = `usage: sw-block ops wal-clear-fault --path FILE --fault-marker-dir DIR --volume-id ID [--volume-lock-dir DIR]
  Clears a volume's WAL fault: with the volume stopped, it recovers the store
  from the media and moves it to a new identity generation. It runs only in a
  boot after the store's last potential mutation: reboot the host, then clear
  ("reboot first:"). The clear's own recovery writes, so a clear interrupted
  after it needs one more reboot before it resumes. A dirty mark of this boot is first recorded as a fault
  ("converted:"). A live holder of the volume refuses it ("held:"). Without a
  fault there is nothing to clear.
`

// walClearExitUncertain: the clear's cleared record is in place but its
// directory sync failed (a crash may bring the fault back); rerun the clear.
const walClearExitUncertain = 3

// runOpsWALClearFault: the operator clear of a WAL fault (v1.1.5 option A).
func runOpsWALClearFault(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("sw-block ops wal-clear-fault", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() { fmt.Fprint(stderr, walClearFaultUsage) }
	path := fs.String("path", "", "the volume's store file")
	markerDir := fs.String("fault-marker-dir", "", "the fault marker directory the volume's blockvolume uses")
	lockDir := fs.String("volume-lock-dir", "", "the host volume lock directory (default "+durable.HostVolumeLockDir+", blockvolume's); locked while the clear runs")
	volumeID := fs.String("volume-id", "", "the volume's ID: names its host volume lock")
	if err := fs.Parse(args); err != nil {
		return ops.VolumeStatusExitInvalid
	}
	if *path == "" || *markerDir == "" || *volumeID == "" || fs.NArg() != 0 {
		fmt.Fprint(stderr, walClearFaultUsage)
		return ops.VolumeStatusExitInvalid
	}
	{
		release, err := lockVolumeOnHostForClear(walClearLockDir(*lockDir), *volumeID)
		if errors.Is(err, storage.ErrWALStoreLocked) {
			fmt.Fprintf(stdout, "held: a live process on this host holds the volume of %s; stop it, then clear\n", *path)
			return ops.VolumeStatusExitUnhealthy
		}
		if err != nil {
			fmt.Fprintf(stderr, "clear failed: %v\n", err)
			return ops.VolumeStatusExitUnhealthy
		}
		defer release()
	}
	res, err := storage.ClearFault(storage.ClearFaultOptions{MarkerDir: *markerDir, StorePath: *path})
	switch {
	case errors.Is(err, storage.ErrWALStoreLocked):
		fmt.Fprintf(stdout, "held: a live process on this host holds %s; stop it, then clear\n", *path)
		return ops.VolumeStatusExitUnhealthy
	case errors.Is(err, storage.ErrClearSameBoot):
		fmt.Fprintf(stdout, "reboot first: the store's last potential mutation was in this boot (an interrupted clear's own recovery counts); reboot the host, then clear %s\n", *path)
		return ops.VolumeStatusExitUnhealthy
	case errors.Is(err, storage.ErrClearOutcomeUncertain):
		fmt.Fprintf(stdout, "outcome uncertain: the cleared record of %s is in place but not durable (%v); a crash may bring the fault back; run the clear again\n", *path, err)
		return walClearExitUncertain
	case err != nil && res.Cleared:
		fmt.Fprintf(stdout, "cleared: %s, with an error after the clear completed (%v); start blockvolume, then reattach the hosts you detached (the target name is unchanged)\n", *path, err)
		return ops.VolumeStatusExitOK
	case err != nil:
		fmt.Fprintf(stderr, "clear failed: %v (the volume stays refused; run the clear again)\n", err)
		return ops.VolumeStatusExitUnhealthy
	case res.Converted:
		fmt.Fprintf(stdout, "converted: %s stopped with unflushed writes in this boot; recorded as a WAL fault; reboot the host, then clear\n", *path)
		return ops.VolumeStatusExitUnhealthy
	case res.AlreadyCleared:
		fmt.Fprintf(stdout, "already cleared: %s holds its completed clear's record (now durable); start blockvolume, then reattach the hosts you detached (the target name is unchanged)\n", *path)
		return ops.VolumeStatusExitOK
	case !res.Cleared:
		fmt.Fprintf(stdout, "nothing to clear: %s has no WAL fault marker and no dirty mark of this boot\n", *path)
		return ops.VolumeStatusExitOK
	}
	fmt.Fprintf(stdout, "cleared: %s; start blockvolume, then reattach the hosts you detached (the target name is unchanged)\n", *path)
	return ops.VolumeStatusExitOK
}

// lockVolumeOnHostForClear takes the host volume lock blockvolume takes from
// before it opens its store (<dir>/<volume id>.lock, opened as blockvolume
// opens it), so no blockvolume of the volume runs or starts meanwhile.
func lockVolumeOnHostForClear(dir, volumeID string) (func(), error) {
	if volumeID == "." || volumeID == ".." || strings.ContainsAny(volumeID, "/\\") {
		return nil, fmt.Errorf("volume id %q is not a plain path element", volumeID)
	}
	path := filepath.Join(dir, volumeID+".lock")
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		f, err = os.OpenFile(path, os.O_CREATE|os.O_RDONLY, 0o644)
	}
	if err != nil {
		return nil, fmt.Errorf("volume lock: %w", err)
	}
	if err := storage.LockWALStoreFile(f); err != nil {
		_ = f.Close()
		return nil, err
	}
	return func() { _ = f.Close() }, nil
}

// walClearLockDir is the host volume lock directory the clear takes:
// blockvolume's (durable.HostVolumeLockDir) unless given.
func walClearLockDir(flagValue string) string {
	if flagValue == "" {
		return durable.HostVolumeLockDir
	}
	return flagValue
}
