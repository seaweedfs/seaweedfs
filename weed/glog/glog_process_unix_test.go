//go:build unix

package glog

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// A server that starts must not remove the log that another one on the machine
// is writing, however many servers there are.
func TestNewLogLeavesTheLogsOthersWrite(t *testing.T) {
	onceLogDirs.Do(createLogDirs)
	defer func(previous []string) { logDirs = previous }(logDirs)
	dir := t.TempDir()
	logDirs = []string{dir}

	other := exec.Command("sleep", "300")
	if err := other.Start(); err != nil {
		t.Skip(err)
	}
	stopped := false
	stop := func() {
		if !stopped {
			stopped = true
			other.Process.Kill()
			other.Wait()
		}
	}
	defer stop()

	start := time.Now().Add(-100 * time.Hour)
	logOf := func(id, hour int) string {
		name := fmt.Sprintf("%s%s.%d", prefix("INFO"), start.Add(time.Duration(hour)*time.Hour).Format("20060102-150405"), id)
		if err := os.WriteFile(filepath.Join(dir, name), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		return name
	}
	there := func(name string) bool {
		_, err := os.Stat(filepath.Join(dir, name))
		return err == nil
	}
	newLog := func(hour int) {
		t.Helper()
		f, _, err := create("INFO", start.Add(time.Duration(hour)*time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		f.Close()
	}

	rotated := logOf(other.Process.Pid, 0)
	open := logOf(other.Process.Pid, 1)
	// No process has an id this high.
	var ended []string
	for i := 0; i < MaxFileCount+2; i++ {
		ended = append(ended, logOf(1<<30+i, 2+i))
	}

	newLog(50)
	if !there(open) {
		t.Errorf("the log that process %d writes was removed", other.Process.Pid)
	}
	if there(rotated) || there(ended[0]) {
		t.Error("the oldest logs nobody writes any more are still there")
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	// One link, the log in use, and the files that count against the limit.
	if len(entries) != 1+1+MaxFileCount {
		t.Errorf("%d entries, want %d: %v", len(entries), 2+MaxFileCount, entries)
	}

	stop()
	newLog(51)
	if there(open) {
		t.Error("the log of a process that ended is not counted against the limit")
	}
}

// The local time in the names goes back when daylight saving time ends, and a
// compressed file is newer than the one its process went on with.
func TestLogInUseIsTheOneWrittenLast(t *testing.T) {
	other := exec.Command("sleep", "300")
	if err := other.Start(); err != nil {
		t.Skip(err)
	}
	defer func() {
		other.Process.Kill()
		other.Wait()
	}()

	dir := t.TempDir()
	now := time.Now()
	logOf := func(stamp, suffix string, written time.Time) string {
		name := fmt.Sprintf("%s%s.%d", prefix("INFO"), stamp, other.Process.Pid)
		file := filepath.Join(dir, name+suffix)
		if err := os.WriteFile(file, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(file, written, written); err != nil {
			t.Fatal(err)
		}
		return name
	}
	open := logOf("20261101-010500", "", now.Add(-time.Minute))
	closed := logOf("20261101-015500", "", now.Add(-2*time.Minute))
	compressed := logOf("20261101-015600", ".gz", now)

	rest := withoutLogsInUse(dir, []string{open, closed, compressed})
	if len(rest) != 2 || rest[0] != closed || rest[1] != compressed {
		t.Errorf("counted %v, want all but %s", rest, open)
	}
}
