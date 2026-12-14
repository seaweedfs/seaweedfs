package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc"
)

// The process boundary is the judge: the parent neither drains a blocked
// stderr pipe nor substitutes its timeout for the child's selected exit.
func TestHolderLastExitChild(t *testing.T) {
	mode := os.Getenv("HOLDER_LAST_EXIT_CHILD")
	if mode == "" {
		return
	}
	// Each child models a fresh holder, independent of any terminal choice
	// made by an earlier test in the parent process.
	signal.Reset(syscall.SIGPIPE)
	root := os.Getenv("HOLDER_LAST_EXIT_ROOT")
	if strings.HasPrefix(mode, "arguments") {
		t.Setenv("SW_BLOCK_ISCSI_CHAP_USERNAME", "")
		t.Setenv("SW_BLOCK_ISCSI_CHAP_SECRET", "")
		os.Args = []string{"blockvolume", "--durable-root", root, "--log-level", "invalid"}
		if mode == "arguments blocked stderr" {
			os.Args = []string{"blockvolume", "--durable-root", root, "--" + strings.Repeat("unknown", 65536)}
		}
		required := []string{"--master", "127.0.0.1:1", "--server-id", "s", "--volume-id", "v", "--replica-id", "r", "--data-addr", "127.0.0.1:0", "--ctrl-addr", "127.0.0.1:0"}
		switch mode {
		case "arguments notice":
			os.Args = append([]string{"blockvolume"}, append(required, "--iscsi-listen", "127.0.0.1:0", "--iscsi-iqn", "iqn.example", "--iscsi-chap-username", "example")...)
		case "arguments help":
			os.Args = []string{"blockvolume", "--help"}
		case "arguments layout":
			os.Args = append(os.Args, "--volume-id", "volume-a", "--layout-id", "1234567890abcdef1234567890abcdef")
		case "arguments sidecar":
			os.Args = append(os.Args, "--volume-id", "volume-a.bin.chunk")
		}
		main()
		return
	}
	if mode == "startup" {
		// Like volume_lock_flag_test, this in-process flag parser uses the
		// test lock override outside systemd, even when its test runner is a unit.
		t.Setenv("INVOCATION_ID", "")
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		master := grpc.NewServer()
		control.RegisterLifecycleServiceServer(master, &storeRecordMaster{mode: "creating"})
		go master.Serve(listener)
		f, err := parseFlags([]string{"--master", listener.Addr().String(), "--server-id", "server-a",
			"--volume-id", "volume-a", "--replica-id", "replica-a", "--data-addr", "127.0.0.1:0",
			"--ctrl-addr", "127.0.0.1:0", "--durable-root", root, "--durable-impl", "walstore",
			"--volume-lock-dir-test-only", filepath.Join(root, "locks"), "--status-addr", "127.0.0.1:0"})
		if err != nil {
			t.Fatal(err)
		}
		original := os.Stderr
		reader, writer, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		os.Stderr = writer
		go func() {
			scanner := bufio.NewScanner(reader)
			for scanner.Scan() {
				line := scanner.Text()
				fmt.Fprintln(original, line)
				if strings.Contains(line, "durable recovered:") {
					process, _ := os.FindProcess(os.Getpid())
					_ = process.Signal(os.Interrupt)
				}
			}
		}()
		os.Exit(run(f))
	}
	code, _ := strconv.Atoi(os.Getenv("HOLDER_LAST_EXIT_CODE"))
	reason := os.Getenv("HOLDER_LAST_EXIT_REASON")
	detail := "the deciding condition"
	if mode == "blocked stderr" {
		detail = strings.Repeat("detail ", 65536)
	}
	f := flags{durableRoot: root, volumeID: "volume-a", serverID: "server-a", replicaID: "replica-a", layoutID: "1234567890abcdef1234567890abcdef", workspaceLease: true}
	status := superviseProcessFor(context.Background(), f, func(e *processExit) int {
		if mode == "write error" || mode == "blocked write" {
			e.observe = func(out workspaceExit) <-chan struct{} {
				return beginExitDiagnosticsUsing(f, out, os.Stderr, func(string, []byte, time.Time) error {
					if mode == "blocked write" {
						select {}
					}
					errno, _ := strconv.Atoi(os.Getenv("HOLDER_LAST_EXIT_ERRNO"))
					return syscall.Errno(errno)
				})
			}
		}
		selected := e.result(workspaceExit{code: code, reason: reason, detail: detail, facts: holderExitFacts{Generation: 19}})
		if mode == "cleanup log" {
			log.Printf("cleanup after terminal holder decision")
		}
		return selected
	})
	os.Exit(status)
}

func holderLastExitChild(t *testing.T, mode, root string, code int, reason string, stderr io.Writer) ([]byte, time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestHolderLastExitChild$")
	cmd.Env = append(os.Environ(), "HOLDER_LAST_EXIT_CHILD="+mode, "HOLDER_LAST_EXIT_ROOT="+root,
		"HOLDER_LAST_EXIT_CODE="+strconv.Itoa(code), "HOLDER_LAST_EXIT_REASON="+reason)
	var stdout, captured bytes.Buffer
	cmd.Stdout = &stdout
	if stderr == nil {
		cmd.Stderr = &captured
	} else {
		cmd.Stderr = stderr
	}
	start := time.Now()
	err := cmd.Run()
	elapsed := time.Since(start)
	got := 0
	if err != nil {
		var exit *exec.ExitError
		if !errors.As(err, &exit) {
			t.Fatalf("child did not exit itself: %v %s", err, append(captured.Bytes(), stdout.Bytes()...))
		}
		got = exit.ExitCode()
	}
	if ctx.Err() != nil || got != code {
		t.Fatalf("child exit=%d want=%d elapsed=%s parent=%v: %s", got, code, elapsed, ctx.Err(), append(captured.Bytes(), stdout.Bytes()...))
	}
	return captured.Bytes(), elapsed
}

// decisionRecord is the JSON the decision line ("exiting ... record=") carries;
// the final "exited" line follows it on the next line.
func decisionRecord(out []byte) []byte {
	at := bytes.Index(out, []byte("record="))
	if at < 0 {
		return nil
	}
	rec := out[at+len("record="):]
	if nl := bytes.IndexByte(rec, '\n'); nl >= 0 {
		rec = rec[:nl]
	}
	return bytes.TrimSpace(rec)
}

func TestHolderLastExitRecordAndFinalLineAgree(t *testing.T) {
	for _, tc := range []struct {
		code   int
		reason string
	}{{0, "signal"}, {0, "revoked"}, {1, "storage_open_failed"}, {74, "durability_unknown"},
		{75, "lease_expired"}, {78, "superseded"}, {79, "revoked"}, {2, "invalid_arguments"}} {
		t.Run(fmt.Sprintf("%d-%s", tc.code, tc.reason), func(t *testing.T) {
			root := t.TempDir()
			mode := "decision"
			if tc.code == 2 {
				mode = "arguments"
			}
			line, _ := holderLastExitChild(t, mode, root, tc.code, tc.reason, nil)
			recordName := ".last-exit-7fcee37a07499603ba45ee100d8e667e.json"
			if tc.code == 2 {
				recordName = ".last-exit.json"
			}
			raw, err := os.ReadFile(filepath.Join(root, recordName))
			if err != nil {
				t.Fatal(err)
			}
			var record holderExitRecord
			if err := json.Unmarshal(raw, &record); err != nil {
				t.Fatal(err)
			}
			reason := tc.reason
			if tc.code == 0 && reason == "revoked" {
				reason = "released"
			}
			if record.Code != tc.code || record.Reason != reason || record.Detail == "" || record.Facts.PID <= 0 || record.DecidedAt.IsZero() {
				t.Fatalf("lost decision fields: %+v", record)
			}
			if got, ok := holderExitReasons[record.Reason]; !ok || got != record.Code {
				t.Fatalf("record not in registry: %+v", record)
			}
			if got := decisionRecord(line); got == nil || !bytes.Equal(got, bytes.TrimSpace(raw)) {
				t.Fatalf("decision line differs from record: %s / %s", line, raw)
			}
			if final := fmt.Sprintf("blockvolume: exited status=%d reason=%s drained=true", record.Code, record.Reason); !bytes.Contains(line, []byte(final)) {
				t.Fatalf("final line differs from record, want %q: %s", final, line)
			}
			if tc.code != 2 && (record.Facts.VolumeID != "volume-a" || record.Facts.Generation != 19 || record.Facts.ServerID != "server-a" || record.Facts.LayoutID != "1234567890abcdef1234567890abcdef") {
				t.Fatalf("deciding facts missing: %+v", record.Facts)
			}
		})
	}
}

func TestHolderExitRegistryMatchesPublishedClasses(t *testing.T) {
	raw, err := os.ReadFile("../../docs/holder-exit-record.md")
	if err != nil {
		t.Fatal(err)
	}
	seen := make(map[string]bool)
	for _, line := range strings.Split(string(raw), "\n") {
		cells := strings.Split(line, "|")
		if len(cells) != 4 {
			continue
		}
		code, err := strconv.Atoi(strings.TrimSpace(cells[1]))
		if err != nil {
			continue
		}
		for _, value := range strings.Split(cells[2], ",") {
			reason := strings.Trim(strings.TrimSpace(value), "`")
			if registered, ok := holderExitReasons[reason]; !ok || registered != code || seen[reason] {
				t.Errorf("published reason %q class=%d registered=%d present=%v duplicate=%v", reason, code, registered, ok, seen[reason])
			}
			seen[reason] = true
		}
	}
	for reason := range holderExitReasons {
		if !seen[reason] {
			t.Errorf("reason %q has no published class", reason)
		}
	}
}

func TestHolderLastExitRejectsUnregisteredReasonClass(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		code         int
	}{{"missing", "", 1}, {"unknown", "unknown_reason", 75}, {"wrong class", "revoked", 75}} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			line, _ := holderLastExitChild(t, "decision", root, tc.code, tc.reason, nil)
			raw, err := os.ReadFile(filepath.Join(root, ".last-exit-7fcee37a07499603ba45ee100d8e667e.json"))
			if err != nil {
				t.Fatal(err)
			}
			var record holderExitRecord
			if err := json.Unmarshal(raw, &record); err != nil {
				t.Fatal(err)
			}
			if record.Code != tc.code || record.Reason != "unregistered" || record.Detail != "the deciding condition" {
				t.Fatalf("invalid reason changed code/detail or escaped guard: %+v", record)
			}
			if bytes.Count(line, []byte("blockvolume: ERROR unregistered exit reason")) != 1 {
				t.Fatalf("want one registry error: %s", line)
			}
			if got := decisionRecord(line); got == nil || !bytes.Equal(got, bytes.TrimSpace(raw)) {
				t.Fatalf("decision line differs from guarded record: %s / %s", line, raw)
			}
		})
	}
}

func TestHolderGeometryExitReasonsHaveRegisteredClasses(t *testing.T) {
	for _, tc := range []struct {
		code   int
		reason string
	}{{75, "volume_record_unavailable"}, {78, "geometry_refused"}} {
		if reason := geometryExitReason(tc.code); reason != tc.reason {
			t.Errorf("geometry status %d: reason=%q want=%q", tc.code, reason, tc.reason)
		} else if registered, ok := holderExitReasons[reason]; !ok || registered != tc.code {
			t.Errorf("geometry status %d: reason=%q registered=%d present=%v", tc.code, reason, registered, ok)
		}
	}
}

func TestHolderLastExitNamesRemainInsideEachVolumeState(t *testing.T) {
	root := t.TempDir()
	for volume, want := range map[string]string{
		"a": filepath.Join(root, ".last-exit-ca978112ca1bbdcafac231b39a23dc4d.json"), "b": filepath.Join(root, ".last-exit-3e23e8160039594a33894f6564e1b134.json"),
		"": filepath.Join(root, ".last-exit.json"), "../escape": "", `..\escape`: "", ".": "", "..": "",
	} {
		if got := lastExitPath(flags{durableRoot: root, volumeID: volume}); got != want {
			t.Errorf("volume=%q path=%q want=%q", volume, got, want)
		}
	}
}

func TestHolderLastExitUnwritableStatePreservesStatus(t *testing.T) {
	root := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(root, []byte("existing file"), 0600); err != nil {
		t.Fatal(err)
	}
	line, elapsed := holderLastExitChild(t, "decision", root, 75, "lease_expired", nil)
	if elapsed > exitDiagnosticBudget+2*time.Second {
		t.Fatalf("failed record delayed exit: %s", elapsed)
	}
	if !bytes.Contains(line, []byte("last-exit record unavailable:")) {
		t.Fatalf("missing failed-record diagnostic: %s", line)
	}
	if _, err := os.Stat(filepath.Join(root, ".last-exit-7fcee37a07499603ba45ee100d8e667e.json")); err == nil {
		t.Fatal("a refused write created a record")
	}
}

func TestHolderLastExitBlockedStderrPreservesStatus(t *testing.T) {
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close() // deliberately never read from it
	defer writer.Close()
	root := t.TempDir()
	_, elapsed := holderLastExitChild(t, "blocked stderr", root, 79, "revoked", writer)
	if elapsed < exitDiagnosticBudget/2 || elapsed > exitDiagnosticBudget+2*time.Second {
		t.Fatalf("blocked final line did not use the fixed budget: %s", elapsed)
	}
	if _, err := os.Stat(filepath.Join(root, ".last-exit-7fcee37a07499603ba45ee100d8e667e.json")); err != nil {
		t.Fatalf("blocked logging prevented independent file output: %v", err)
	}
}

func TestHolderLastExitArgumentParserCannotBlockBeforeDecision(t *testing.T) {
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	defer writer.Close()
	root := t.TempDir()
	_, elapsed := holderLastExitChild(t, "arguments blocked stderr", root, 2, "invalid_arguments", writer)
	if elapsed > exitDiagnosticBudget+2*time.Second {
		t.Fatalf("argument error stalled before decision: %s", elapsed)
	}
	raw, err := os.ReadFile(filepath.Join(root, ".last-exit.json"))
	if err != nil {
		t.Fatal(err)
	}
	var record holderExitRecord
	if err := json.Unmarshal(raw, &record); err != nil || record.Code != 2 || record.Reason != "invalid_arguments" {
		t.Fatalf("argument error lost its typed record: %s %v", raw, err)
	}
}

func TestHolderLastExitStorageErrorsAndStalledWritePreserveStatus(t *testing.T) {
	for _, errno := range []syscall.Errno{syscall.ENOSPC, syscall.EROFS, syscall.EIO} {
		t.Run(errno.Error(), func(t *testing.T) {
			t.Setenv("HOLDER_LAST_EXIT_ERRNO", strconv.Itoa(int(errno)))
			root := t.TempDir()
			line, elapsed := holderLastExitChild(t, "write error", root, 74, "durability_unknown", nil)
			if elapsed > exitDiagnosticBudget+2*time.Second || bytes.Count(line, []byte("last-exit record unavailable:")) != 1 {
				t.Fatalf("unbounded or missing diagnostic: %s %s", elapsed, line)
			}
			if _, err := os.Stat(filepath.Join(root, ".last-exit-7fcee37a07499603ba45ee100d8e667e.json")); !os.IsNotExist(err) {
				t.Fatalf("write failure left a record: %v", err)
			}
		})
	}
	root := t.TempDir()
	_, elapsed := holderLastExitChild(t, "blocked write", root, 78, "superseded", nil)
	if elapsed < exitDiagnosticBudget/2 || elapsed > exitDiagnosticBudget+2*time.Second {
		t.Fatalf("stalled file write delayed exit: %s", elapsed)
	}
}

func TestHolderLastExitStaleOrGarbageDoesNotDecideStartup(t *testing.T) {
	t.Setenv("INVOCATION_ID", "systemd-test-runner")
	// The same durable startup and signal shutdown must complete whether the state directory
	// has no diagnostic, a previous permanent exit, or unreadable JSON.
	for _, previous := range []string{"", `{"code":79,"reason":"revoked"}`, "not JSON"} {
		root := t.TempDir()
		if previous != "" {
			if err := os.WriteFile(filepath.Join(root, ".last-exit-7fcee37a07499603ba45ee100d8e667e.json"), []byte(previous), 0600); err != nil {
				t.Fatal(err)
			}
		}
		line, _ := holderLastExitChild(t, "startup", root, 0, "signal", nil)
		if !bytes.Contains(line, []byte("durable recovered:")) {
			t.Fatalf("startup did not reach durable recovery: %s", line)
		}
		raw, err := os.ReadFile(filepath.Join(root, ".last-exit-7fcee37a07499603ba45ee100d8e667e.json"))
		if err != nil {
			t.Fatal(err)
		}
		var got holderExitRecord
		if err := json.Unmarshal(raw, &got); err != nil || got.Code != 0 || got.Reason != "signal" {
			t.Fatalf("old record affected start: %s / %v", raw, err)
		}
	}
}

func TestHolderHelpStaysMultiline(t *testing.T) {
	line, _ := holderLastExitChild(t, "arguments help", t.TempDir(), 2, "invalid_arguments", nil)
	if !bytes.Contains(line, []byte("Usage of blockvolume:\n")) || !bytes.Contains(line, []byte("\n  -master")) {
		t.Fatalf("help lost its readable lines: %s", line)
	}
}
func TestHolderInvalidLayoutArgumentsDoNotWriteBaseRoot(t *testing.T) {
	root := t.TempDir()
	holderLastExitChild(t, "arguments layout", root, 2, "invalid_arguments", nil)
	entries, err := os.ReadDir(root)
	if err != nil || len(entries) != 0 {
		t.Fatalf("unresolved layout wrote base root: %v %v", entries, err)
	}
}
func TestHolderExitRecordCannotBecomeChunkMetadata(t *testing.T) {
	t.Setenv("INVOCATION_ID", "systemd-test-runner")
	root := t.TempDir()
	holderLastExitChild(t, "arguments sidecar", root, 2, "invalid_arguments", nil)
	data, err := os.ReadFile(filepath.Join(root, ".last-exit-ec9931e7905df93a21bc2b48313ed24d.json"))
	if err != nil {
		t.Fatal(err)
	}
	var recorded holderExitRecord
	if err := json.Unmarshal(data, &recorded); err != nil {
		t.Fatal(err)
	}
	if recorded.Version != 1 || recorded.Code != 2 || recorded.Reason != "invalid_arguments" || recorded.Facts.VolumeID != "volume-a.bin.chunk" {
		t.Fatalf("missing sidecar-like volume diagnostic: %+v", recorded)
	}
	line, _ := holderLastExitChild(t, "startup", root, 0, "signal", nil)
	if !bytes.Contains(line, []byte("durable recovered:")) {
		t.Fatalf("diagnostic blocked walstore startup: %s", line)
	}
}
func TestHolderParserNoticesUseSuppliedWriter(t *testing.T) {
	t.Setenv("SW_BLOCK_ISCSI_CHAP_USERNAME", "")
	t.Setenv("SW_BLOCK_ISCSI_CHAP_SECRET", "")
	required := []string{"--master", "127.0.0.1:1", "--server-id", "s", "--volume-id", "v", "--replica-id", "r", "--data-addr", "127.0.0.1:0", "--ctrl-addr", "127.0.0.1:0"}
	for _, tc := range []struct {
		name string
		args []string
	}{
		{"iscsi", []string{"--iscsi-listen", "127.0.0.1:0", "--iscsi-iqn", "iqn.example"}},
		{"nvme", []string{"--nvme-listen", "127.0.0.1:0", "--nvme-subsysnqn", "nqn.example"}},
		{"ublk", []string{"--ublk-device", "0"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var output bytes.Buffer
			_, err := parseFlagsWithOutput(append(append([]string{}, required...), tc.args...), os.ReadFile, &output)
			if err != nil || !strings.Contains(output.String(), tc.name+" enabled: t1-readiness auto-enabled") {
				t.Fatalf("successful parser lost its notice: %v %s", err, output.String())
			}
		})
	}
}
