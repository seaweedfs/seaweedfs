//go:build darwin || freebsd || linux

package command

import (
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"testing"
)

func TestRunFuseDoesNotSkipOptionAfterConcurrentWriters(t *testing.T) {
	oldUmask := mountOptions.umaskString
	oldWriters := mountOptions.concurrentWriters
	oldReaders := mountOptions.concurrentReaders
	oldFuseCommandPid := mountOptions.fuseCommandPid
	oldDir := mountOptions.dir
	defer func() {
		mountOptions.umaskString = oldUmask
		mountOptions.concurrentWriters = oldWriters
		mountOptions.concurrentReaders = oldReaders
		mountOptions.fuseCommandPid = oldFuseCommandPid
		mountOptions.dir = oldDir

		recovered := recover()
		if recovered == nil {
			t.Fatal("expected invalid concurrentReaders option to be parsed")
		}
		if !strings.Contains(fmt.Sprint(recovered), "concurrentReaders") {
			t.Fatalf("expected concurrentReaders parse error, got %v", recovered)
		}
	}()

	runFuse(cmdMount, []string{
		"/mnt",
		"-o",
		"child=1,concurrentWriters=2,concurrentReaders=bad,umask=bad",
	})
}

func TestRunFuseSetsVolumeName(t *testing.T) {
	oldVolumeName := mountOptions.volumeName
	oldConcurrentReaders := mountOptions.concurrentReaders
	oldDir := mountOptions.dir
	defer func() {
		gotVolumeName := mountOptions.volumeName
		mountOptions.volumeName = oldVolumeName
		mountOptions.concurrentReaders = oldConcurrentReaders
		mountOptions.dir = oldDir

		recovered := recover()
		if recovered == nil {
			t.Fatal("expected invalid concurrentReaders option to be parsed")
		}
		if gotVolumeName == nil {
			t.Fatal("expected -o volumeName=MyDisk to set mountOptions.volumeName, got nil")
		}
		if *gotVolumeName != "MyDisk" {
			t.Fatalf("expected -o volumeName=MyDisk to set mountOptions.volumeName, got %q", *gotVolumeName)
		}
	}()

	runFuse(cmdMount, []string{
		"/mnt",
		"-o",
		"volumeName=MyDisk,concurrentReaders=bad",
	})
}

func TestRunFuseSetsFilerTokenFile(t *testing.T) {
	oldTokenFile := mountOptions.filerTokenFile
	oldConcurrentReaders := mountOptions.concurrentReaders
	oldDir := mountOptions.dir
	defer func() {
		got := mountOptions.filerTokenFile
		mountOptions.filerTokenFile = oldTokenFile
		mountOptions.concurrentReaders = oldConcurrentReaders
		mountOptions.dir = oldDir

		if recover() == nil {
			t.Fatal("expected invalid concurrentReaders option to be parsed")
		}
		if got == nil || *got != "/run/seaweedfs/token" {
			t.Fatalf("-o filer.tokenFile did not set mountOptions.filerTokenFile, got %v", got)
		}
	}()

	runFuse(cmdMount, []string{
		"/mnt",
		"-o",
		"filer.tokenFile=/run/seaweedfs/token,concurrentReaders=bad",
	})
}

func TestRunFuseSetsAppendDirectIO(t *testing.T) {
	oldAppendDirectIO := mountOptions.appendDirectIO
	oldConcurrentReaders := mountOptions.concurrentReaders
	oldDir := mountOptions.dir
	defer func() {
		got := mountOptions.appendDirectIO
		mountOptions.appendDirectIO = oldAppendDirectIO
		mountOptions.concurrentReaders = oldConcurrentReaders
		mountOptions.dir = oldDir

		if recover() == nil {
			t.Fatal("expected invalid concurrentReaders option to be parsed")
		}
		if got == nil || !*got {
			t.Fatalf("-o appendDirectIO=true did not set mountOptions.appendDirectIO, got %v", got)
		}
	}()

	runFuse(cmdMount, []string{
		"/mnt",
		"-o",
		"appendDirectIO=true,concurrentReaders=bad",
	})
}

func TestWaitForMountChild(t *testing.T) {
	start := func(t *testing.T, script string) *os.Process {
		t.Helper()
		child, err := os.StartProcess("/bin/sh", []string{"sh", "-c", script}, &os.ProcAttr{})
		if err != nil {
			t.Fatalf("start child: %v", err)
		}
		return child
	}

	t.Run("child signals ready", func(t *testing.T) {
		ready := make(chan os.Signal, 1)
		signal.Notify(ready, syscall.SIGUSR1)
		defer signal.Stop(ready)
		child := start(t, "kill -USR1 $PPID; sleep 30")
		defer child.Kill()
		if got := waitForMountChild(ready, child); got != 0 {
			t.Fatalf("exit status = %d, want 0", got)
		}
	})

	t.Run("child signals ready then exits", func(t *testing.T) {
		ready := make(chan os.Signal, 1)
		signal.Notify(ready, syscall.SIGUSR1)
		defer signal.Stop(ready)
		if got := waitForMountChild(ready, start(t, "kill -USR1 $PPID; exit 3")); got != 0 {
			t.Fatalf("exit status = %d, want 0", got)
		}
	})

	t.Run("child fails before ready", func(t *testing.T) {
		if got := waitForMountChild(make(chan os.Signal), start(t, "exit 3")); got != 3 {
			t.Fatalf("exit status = %d, want 3", got)
		}
	})

	t.Run("child exits cleanly before ready", func(t *testing.T) {
		if got := waitForMountChild(make(chan os.Signal), start(t, "exit 0")); got != 1 {
			t.Fatalf("exit status = %d, want 1", got)
		}
	})
}
