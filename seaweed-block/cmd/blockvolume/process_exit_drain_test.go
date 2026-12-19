package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"testing"
	"time"
)

// TestStopDrainChild is the child of the stop-drain tests: a holder whose
// signal (or decision) has been taken and whose drain then returns, fails or
// never returns.
func TestStopDrainChild(t *testing.T) {
	mode := os.Getenv("STOP_DRAIN_CHILD")
	if mode == "" {
		t.Skip("child process only")
	}
	f := flags{durableRoot: os.Getenv("STOP_DRAIN_ROOT"), volumeID: "volume-a"}
	ctx := context.Background()
	if mode != "lease_expired" {
		signaled, cancel := context.WithCancel(ctx)
		cancel() // the stop signal has arrived
		ctx = signaled
	}
	os.Exit(superviseProcessFor(ctx, f, func(e *processExit) int {
		switch mode {
		case "hung":
			time.Sleep(time.Hour) // a drain that never returns (a sleep, so the runtime sees no deadlock)
		case "lease_expired":
			return e.result(workspaceExit{code: exitWorkspaceRetry, reason: "lease_expired"})
		}
		return 0
	}))
}

func stopDrainChild(t *testing.T, mode string, limit time.Duration) (int, string, holderExitRecord, time.Duration) {
	t.Helper()
	root := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestStopDrainChild$")
	cmd.Env = append(os.Environ(), "STOP_DRAIN_CHILD="+mode, "STOP_DRAIN_ROOT="+root)
	start := time.Now()
	out, err := cmd.CombinedOutput()
	took := time.Since(start)
	if ctx.Err() != nil {
		t.Fatalf("%s: no exit within %v:\n%s", mode, limit, out)
	}
	code := 0
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		code = exit.ExitCode()
	} else if err != nil {
		t.Fatal(err)
	}
	var record holderExitRecord
	raw, err := os.ReadFile(lastExitPath(flags{durableRoot: root, volumeID: "volume-a"}))
	if err != nil || json.Unmarshal(raw, &record) != nil {
		t.Fatalf("%s: last-exit record: %v %q", mode, err, raw)
	}
	return code, string(out), record, took
}

// The decision line ("exiting") is printed when the outcome is chosen, before
// the drain; one final line ("exited") follows once the drain has ended, so a
// stop that hangs after its decision does not look finished in the log.
func TestProcessExitPrintsTheFinalLineAfterTheDrain(t *testing.T) {
	for _, row := range []struct {
		mode, final string
		code        int
	}{
		{"drained", `blockvolume: exited status=0 reason=signal drained=true after=[0-9.]+s`, 0},
		{"lease_expired", `blockvolume: exited status=75 reason=lease_expired drained=true after=[0-9.]+s`, exitWorkspaceRetry},
	} {
		code, out, record, _ := stopDrainChild(t, row.mode, 20*time.Second)
		if code != row.code || record.Code != row.code {
			t.Fatalf("%s: exit %d record %d, want %d:\n%s", row.mode, code, record.Code, row.code, out)
		}
		decided := strings.Index(out, "blockvolume: exiting status=")
		final := regexp.MustCompile(row.final).FindStringIndex(out)
		if decided < 0 || final == nil || final[0] < decided || strings.Count(out, "blockvolume: exited ") != 1 {
			t.Fatalf("%s: want the decision line, then exactly one final line %q:\n%s", row.mode, row.final, out)
		}
	}
}

// A clean stop (code 0) whose drain never ends gives up at its own bound,
// inside the units' TimeoutStopSec, instead of waiting for the service
// manager's kill; the last-exit record, the final line and the exit status
// all say drain_timeout.
func TestProcessStopDrainIsBoundedAndRecorded(t *testing.T) {
	if testing.Short() {
		t.Skip("waits the 25 s drain bound")
	}
	code, out, record, took := stopDrainChild(t, "hung", 30*time.Second)
	if took > 26*time.Second {
		t.Fatalf("exit after %v, over the 25 s bound:\n%s", took, out)
	}
	if code != 1 || record.Code != 1 || record.Reason != "drain_timeout" {
		t.Fatalf("exit %d record %+v, want 1 drain_timeout:\n%s", code, record, out)
	}
	if !regexp.MustCompile(`blockvolume: exited status=1 reason=drain_timeout drained=false after=2[5-6](\.[0-9]+)?s`).MatchString(out) {
		t.Fatalf("final line missing:\n%s", out)
	}
}
