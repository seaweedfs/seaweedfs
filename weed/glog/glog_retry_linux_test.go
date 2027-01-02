package glog

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// useLogDir sends the log files of a test to dir and returns a function that
// moves the clock on.
func useLogDir(t *testing.T, dir string) (later func(time.Duration)) {
	t.Helper()
	setFlags()
	onceLogDirs.Do(createLogDirs)
	previousDirs := logDirs
	previousFiles := logging.swap([numSeverity]flushSyncWriter{})
	previousNow := timeNow
	now := time.Now()
	timeNow = func() time.Time { return now }
	logDirs = []string{dir}
	t.Cleanup(func() {
		logging.lockAndFlushAll()
		logging.swap(previousFiles)
		logging.mu.Lock()
		logging.filesRetryAt = time.Time{}
		logging.mu.Unlock()
		logDirs, timeNow = previousDirs, previousNow
	})
	return func(d time.Duration) { now = now.Add(d) }
}

func logFiles(t *testing.T, dir, severity string) string {
	t.Helper()
	logging.lockAndFlushAll()
	names, err := filepath.Glob(filepath.Join(dir, "*.log."+severity+".*"))
	if err != nil {
		t.Fatal(err)
	}
	var all strings.Builder
	for _, name := range names {
		data, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		all.Write(data)
	}
	return all.String()
}

// toStderr returns a function that ends the capture of standard error and
// returns what was written there.
func toStderr(t *testing.T) func() string {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "stderr")
	if err != nil {
		t.Fatal(err)
	}
	previous := os.Stderr
	os.Stderr = f
	t.Cleanup(func() { os.Stderr = previous; f.Close() })
	return func() string {
		data, err := os.ReadFile(f.Name())
		if err != nil {
			t.Fatal(err)
		}
		return string(data)
	}
}

// A disk that was full for a while must not silence the log until the server is
// started again, and no message is lost: those the files did not take are on
// standard error.
func TestLogGoesOnOnceTheDiskHasRoom(t *testing.T) {
	defer func(previous presetBool) { logging.alsoToStderr = previous }(logging.alsoToStderr)
	for _, tc := range []struct {
		name               string
		json, alsoToStderr bool
	}{
		{"text", false, false},
		{"json", true, false},
		{"every line on standard error anyway", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer SetJSONMode(IsJSONMode())
			SetJSONMode(tc.json)
			logging.alsoToStderr = presetBool{value: tc.alsoToStderr, explicit: true}
			stderr := toStderr(t)
			dir := t.TempDir()
			later := useLogDir(t, dir)
			full, err := os.OpenFile("/dev/full", os.O_WRONLY, 0)
			if err != nil {
				t.Skip(err)
			}
			defer full.Close()
			Warning("before")
			logging.lockAndFlushAll()

			info := logging.file[infoLog].(*syncBuffer)
			room := info.file
			info.file = full
			Info("in the buffer")
			logging.lockAndFlushAll()
			later(time.Second)
			Info("a second later")
			later(filesRetryInterval)
			Info("the disk is still full")

			info.file = room
			later(filesRetryInterval)
			Info("after")
			Warning("and on")

			got, errors := logFiles(t, dir, "INFO"), stderr()
			for _, want := range []string{"before", "after", "and on", "log lines are missing here: write /dev/full: no space left on device"} {
				if strings.Count(got, want) != 1 {
					t.Errorf("%q is %d times in the log:\n%s", want, strings.Count(got, want), got)
				}
			}
			for _, want := range []string{"in the buffer", "a second later", "the disk is still full"} {
				if strings.Count(errors, want) != 1 {
					t.Errorf("%q is %d times on standard error:\n%s", want, strings.Count(errors, want), errors)
				}
			}
			// The file that could be written all the time has a gap as well.
			if got := logFiles(t, dir, "WARNING"); strings.Count(got, "log lines are missing here") != 1 || !strings.Contains(got, "and on") {
				t.Errorf("the log of the warnings is:\n%s", got)
			}
		})
	}
}

// Every line is on standard error once, whether it went there when it was logged,
// was in the buffer, or is too large for the buffer.
func TestLinesOfAFullDiskAreOnStderrOnce(t *testing.T) {
	defer func(previous presetBool) { logging.alsoToStderr = previous }(logging.alsoToStderr)
	logging.alsoToStderr = presetBool{value: false, explicit: true}
	large := strings.Repeat("x", bufferSize)
	for name, last := range map[string]string{
		"flushed":                "",
		"larger than the buffer": "large " + large,
		"no room in the buffer":  "filling " + large[:bufferSize-200],
		"an error without room":  "E filling " + large[:bufferSize-200],
	} {
		t.Run(name, func(t *testing.T) {
			stderr := toStderr(t)
			later := useLogDir(t, t.TempDir())
			full, err := os.OpenFile("/dev/full", os.O_WRONLY, 0)
			if err != nil {
				t.Skip(err)
			}
			defer full.Close()
			Info("start")
			logging.lockAndFlushAll()
			info := logging.file[infoLog].(*syncBuffer)
			room := info.file
			info.file = full
			lines := []string{"info one", "error one", "error two", "info two", "error three"}
			for _, line := range lines {
				if strings.HasPrefix(line, "error") {
					Error(line)
				} else {
					Info(line)
				}
			}
			switch {
			case strings.HasPrefix(last, "E "):
				Error(last)
			case last != "":
				Info(last)
			}
			logging.lockAndFlushAll()
			info.file = room
			later(filesRetryInterval)

			got := stderr()
			if last != "" {
				lines = append(lines, last)
			}
			for _, line := range lines {
				if n := strings.Count(got, " "+line+"\n"); n != 1 {
					t.Errorf("%.20q is %d times on standard error", line, n)
				}
			}
			if n := strings.Count(got, large[:bufferSize-200]); last != "" && n != 1 {
				t.Errorf("the large line is %d times on standard error", n)
			}
		})
	}
}

// The same for a directory that is not there when the first line is written.
func TestLogStartsOnceTheDirectoryIsThere(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "logs")
	later := useLogDir(t, dir)
	stderr := toStderr(t)
	Info("without a directory")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	later(filesRetryInterval)
	Error("with one")
	if got := logFiles(t, dir, "INFO"); !strings.Contains(got, "with one") || strings.Count(got, "log lines are missing here: ") != 1 {
		t.Errorf("the log is %q", got)
	}
	if got := logFiles(t, dir, "ERROR"); !strings.Contains(got, "with one") || strings.Contains(got, "log lines are missing here") {
		t.Errorf("the log of the errors, which lacks none, is %q", got)
	}
	if got := stderr(); strings.Count(got, "without a directory") != 1 {
		t.Errorf("standard error is %q", got)
	}
}

// And for a file that could not be replaced when its time was up.
func TestLogGoesOnAfterAFailedRotation(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "logs")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	later := useLogDir(t, dir)
	Info("before")
	logging.lockAndFlushAll()
	if err := os.Rename(dir, dir+".away"); err != nil {
		t.Fatal(err)
	}
	// The file is a little younger than the clock of the test.
	later(time.Duration(LogRotateHours())*time.Hour + time.Second)
	Info("no directory to rotate into")
	logging.mu.Lock()
	failed := !logging.filesRetryAt.IsZero()
	logging.mu.Unlock()
	if !failed {
		t.Fatal("the file was not replaced, or nothing was wrong with that")
	}
	if err := os.Rename(dir+".away", dir); err != nil {
		t.Fatal(err)
	}
	later(filesRetryInterval)
	Info("after")
	got := logFiles(t, dir, "INFO")
	for _, want := range []string{"before", "after"} {
		if !strings.Contains(got, want) {
			t.Errorf("%q is not in the log:\n%s", want, got)
		}
	}
}

// The file is replaced when the disk has room again, and the one before is removed.
func TestTheFileThatStaysSaysThatLinesAreMissing(t *testing.T) {
	defer func(previous int) { MaxFileCount = previous }(MaxFileCount)
	toStderr(t)
	dir := t.TempDir()
	later := useLogDir(t, dir)
	MaxFileCount = 1
	full, err := os.OpenFile("/dev/full", os.O_WRONLY, 0)
	if err != nil {
		t.Skip(err)
	}
	defer full.Close()
	Info("before")
	logging.lockAndFlushAll()
	info := logging.file[infoLog].(*syncBuffer)
	room := info.file
	info.file = full
	Info("lost")
	logging.lockAndFlushAll()

	info.file = room
	later(time.Duration(LogRotateHours())*time.Hour + filesRetryInterval)
	Info("after")
	got := logFiles(t, dir, "INFO")
	if strings.Contains(got, "before") {
		t.Fatalf("the file before is still there:\n%s", got)
	}
	for _, want := range []string{"log lines are missing here", "after"} {
		if strings.Count(got, want) != 1 {
			t.Errorf("%q is %d times in the log:\n%s", want, strings.Count(got, want), got)
		}
	}
}

// The disk took the file of a severity, and not those of the lower ones.
func TestLogFilesThatAreMissingAreMadeLater(t *testing.T) {
	dir := t.TempDir()
	later := useLogDir(t, dir)
	Error("first")
	logging.mu.Lock()
	logging.file[warningLog], logging.file[infoLog] = nil, nil
	logging.mu.Unlock()

	later(2 * time.Second)
	Info("an INFO file alone")
	Error("second")
	for _, severity := range []string{"ERROR", "WARNING", "INFO"} {
		if got := logFiles(t, dir, severity); !strings.Contains(got, "second") {
			t.Errorf("the %s files lack the message: %q", severity, got)
		}
	}
}

// The dump of all goroutines is on standard error once if the INFO file does not
// take it. Fatal exits, so it runs in a child process.
func TestFatalDumpThatNoFileTakesIsOnStderr(t *testing.T) {
	if mode := os.Getenv("GLOG_TEST_FATAL_DUMP"); mode != "" {
		useLogDir(t, os.Getenv("GLOG_TEST_FATAL_DIR"))
		if mode != "no file" {
			Info("start")
			logging.lockAndFlushAll()
			full, err := os.OpenFile("/dev/full", os.O_WRONLY, 0)
			if err != nil {
				t.Skip(err)
			}
			logging.file[infoLog].(*syncBuffer).file = full
		}
		if mode == "larger than the buffer" {
			for i := 0; i < 3000; i++ {
				go func() { select {} }()
			}
		}
		Fatal("fatal for test")
		return
	}
	for _, mode := range []string{"flushed", "larger than the buffer", "no file"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			if mode == "no file" {
				dir = filepath.Join(dir, "missing")
			}
			cmd := exec.Command(os.Args[0], "-test.run=^TestFatalDumpThatNoFileTakesIsOnStderr$")
			cmd.Env = append(os.Environ(), "GLOG_TEST_FATAL_DUMP="+mode, "GLOG_TEST_FATAL_DIR="+dir)
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			err := cmd.Run()
			if exitErr := (*exec.ExitError)(nil); !errors.As(err, &exitErr) {
				t.Skipf("no /dev/full: %v", err)
			} else if exitErr.ExitCode() != 255 {
				t.Fatalf("child exit = %v, want status 255", err)
			}
			// The main goroutine is in the dump of all goroutines only.
			if n := strings.Count(stderr.String(), "goroutine 1 ["); n != 1 {
				t.Errorf("the dump is %d times on standard error, which has %d bytes", n, stderr.Len())
			}
			if mode == "larger than the buffer" && stderr.Len() < bufferSize {
				t.Errorf("the dump has %d bytes and fits into the buffer", stderr.Len())
			}
		})
	}
}

// A file that is full within the second it was created in must not be replaced
// by one of the same name, which empties it.
func TestRotationKeepsTheLinesOfABusySecond(t *testing.T) {
	dir := t.TempDir()
	later := useLogDir(t, dir)
	defer func(previous uint64) { MaxSize = previous }(MaxSize)
	MaxSize = 1024

	const lines = 100
	for i := range lines {
		Infof("line %d.", i)
	}
	got := logFiles(t, dir, "INFO")
	missing := 0
	for i := range lines {
		if !strings.Contains(got, fmt.Sprintf("line %d.", i)) {
			missing++
		}
	}
	if missing > 0 {
		t.Errorf("%d of %d lines are not in the log", missing, lines)
	}

	later(time.Second)
	Info("the next second")
	logging.lockAndFlushAll()
	if names, _ := filepath.Glob(filepath.Join(dir, "*.log.INFO.*")); len(names) != 2 {
		t.Errorf("the full file was not replaced in the next second: %v", names)
	}
}
