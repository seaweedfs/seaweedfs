//go:build linux

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestLogCollectArgumentHelper(t *testing.T) {
	if os.Getenv("SWB_LOG_COLLECT_CHILD") == "1" {
		time.Sleep(time.Minute)
	}
}

// waitForProcessArg waits until pid's command line holds arg: right after
// a start, or while a wrapper has not yet exec'd, it can read empty or name
// another program.
func waitForProcessArg(t *testing.T, pid int, arg string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		raw, _ := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
		for _, a := range strings.Split(string(raw), "\x00") {
			if a == arg {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("process %d command line never held %s: %q", pid, arg, raw)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestLogCollectFindsCredentialsInProcessArgsBeforeWritingLogs(t *testing.T) {
	const secret = "process-planted-7a71d6e691"
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	// The child starts as a shell that sleeps before it execs the helper,
	// so for a while its command line holds no --api-token: collecting
	// then would miss the credential. The secret reaches the helper through
	// the environment, never the shell's own arguments.
	// The helper runs under a product program's name: a selected process
	// shows its credentials only once it runs a product program.
	product := filepath.Join(t.TempDir(), "blockvolume")
	if err := os.Symlink(exe, product); err != nil {
		t.Fatal(err)
	}
	child := exec.Command("/bin/sh", "-c", `sleep 0.3; exec "$0" -test.run='^TestLogCollectArgumentHelper$' -- --api-token "$SWB_LOG_COLLECT_SECRET"`, product)
	child.Env = append(os.Environ(), "SWB_LOG_COLLECT_CHILD=1", "SWB_LOG_COLLECT_SECRET="+secret)
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = child.Process.Kill(); _ = child.Wait() }()
	waitForProcessArg(t, child.Process.Pid, "--api-token")
	addr, closeMaster := startInspectionMaster(t)
	defer closeMaster()
	dir := t.TempDir()
	file := filepath.Join(dir, "daemon.log")
	bundle := filepath.Join(dir, "bundle")
	os.WriteFile(file, []byte(time.Now().UTC().Format("2006/01/02 15:04:05.000000")+" message "+secret+"\n"), 0600)
	var out, errout bytes.Buffer
	code := run([]string{"shell", "-master", addr, "-server-id", "host-b", "-c", fmt.Sprintf("log.collect -out '%s' -log-file '%s' -pid %d", bundle, file, child.Process.Pid)}, &out, &errout)
	if code != 3 {
		t.Fatalf("exit%d %s", code, &errout)
	}
	raw, err := os.ReadFile(filepath.Join(bundle, "process-001-flags.json"))
	if err != nil {
		t.Fatal(err)
	}
	var args []string
	if json.Unmarshal(raw, &args) != nil || !bytes.Contains(raw, []byte("--api-token")) {
		t.Fatalf("invalid process flags: %s", raw)
	}
	filepath.WalkDir(bundle, func(p string, e os.DirEntry, err error) error {
		if err == nil && !e.IsDir() {
			b, _ := os.ReadFile(p)
			if bytes.Contains(b, []byte(secret)) {
				t.Errorf("process credential escaped in %s", e.Name())
			}
		}
		return err
	})
}
func TestLogCollectJournalsUseBoundsAndHeadSummaryIsReadOnly(t *testing.T) {
	const secret = "unit-planted-2d1bbc76e1"
	dir := t.TempDir()
	argfile := filepath.Join(dir, "journal-args")
	stamp := time.Now().UTC().Format(time.RFC3339Nano)
	old := time.Now().Add(-time.Hour).UTC().Format(time.RFC3339Nano)
	scripts := map[string]string{
		"systemctl":  "#!/bin/sh\nprintf '%s\\n' 'ExecStart=/bin/blockvolume --api-token=" + secret + " --volume-id=v1'\n",
		"journalctl": "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$SWB_JOURNAL_ARGS\"\nprintf '%s\\n' '" + old + " old journal record' '" + stamp + " recent journal record " + secret + "'\n",
	}
	for name, script := range scripts {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(script), 0700); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("SWB_JOURNAL_ARGS", argfile)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	s := inspectionControlServer{}
	control.RegisterClusterEvidenceServiceServer(srv, s)
	control.RegisterWorkspaceServiceServer(srv, s)
	go srv.Serve(ln)
	defer srv.Stop()
	defer ln.Close()
	store := newMemChunkStore()
	useMemChunkStore(t, store)
	v := cliVolume(t, store, "v1", "daily")
	_ = volArgs("volume", v)
	_, before, _ := runChunk(cliArgs("show", volArgs("volume", v))...)
	holder := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/status":
			fmt.Fprint(w, `{"VolumeID":"v1","ReplicaID":"r2","Epoch":2,"FrontendPrimaryReady":true,"Version":"test-rev"}`)
		case "/status/durable":
			fmt.Fprintf(w, `{"Volumes":[{"VolumeID":"v1","Impl":"walstore-chunk","Chunk":{"Attached":true,"Stats":{"LastCutNs":%d,"CutsFailed":0,"PendingUnresolved":false},"Maintenance":{"passesOk":1,"inProgress":false,"currentStartNs":0,"lastPass":{"atNs":%d,"planned":0,"removed":0,"plannedChunks":0,"plannedRoots":0,"plannedSegments":0,"removedChunks":0,"removedRoots":0,"removedSegments":0,"error":"","headGen":7,"headGenError":""}}}}]}`, time.Now().UnixNano(), time.Now().UnixNano())
		case "/status/nvme":
			fmt.Fprint(w, `{"connected":true}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer holder.Close()
	bundle := filepath.Join(dir, "bundle")
	var out, errout bytes.Buffer
	code := run([]string{"shell", "-master", ln.Addr().String(), "-filer", "test-filer", "-server-id", "host-b", "-status-addr", holder.URL, "-c", "log.collect -out '" + bundle + "' -unit sw-blockvolume.service -since 1m -o json"}, &out, &errout)
	if code != 0 {
		m, _ := os.ReadFile(filepath.Join(bundle, "manifest.json"))
		t.Fatalf("complete collection exit%d %s %s manifest%s", code, &out, &errout, m)
	}
	log, err := os.ReadFile(filepath.Join(bundle, "unit-001.log"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(log, []byte("recent journal record")) || bytes.Contains(log, []byte("old journal record")) || bytes.Contains(log, []byte(secret)) {
		t.Fatalf("journal window or redaction: %s", log)
	}
	flags, _ := os.ReadFile(filepath.Join(bundle, "unit-001-flags.txt"))
	if bytes.Contains(flags, []byte(secret)) || !bytes.Contains(flags, []byte("REDACTED")) {
		t.Fatalf("unsafe flags: %s", flags)
	}
	args, _ := os.ReadFile(argfile)
	for _, want := range []string{"--no-pager", "--utc", "--since=", "--until=", "--unit=sw-blockvolume.service"} {
		if !bytes.Contains(args, []byte(want)) {
			t.Fatalf("journal missing %s: %s", want, args)
		}
	}
	for _, arg := range strings.Split(strings.TrimSpace(string(args)), "\n") {
		if strings.HasPrefix(arg, "--since=") || strings.HasPrefix(arg, "--until=") {
			if _, err := time.Parse("2006-01-02 15:04:05.000000 UTC", strings.SplitN(arg, "=", 2)[1]); err != nil {
				t.Fatalf("journal bound is not systemd UTC form: %q", arg)
			}
		}
	}
	_, after, _ := runChunk(cliArgs("show", volArgs("volume", v))...)
	if before != after {
		t.Fatal("collection changed HEAD")
	}
	head, err := os.ReadFile(filepath.Join(bundle, "volume-001-head.json"))
	if err != nil || !bytes.Contains(head, []byte("daily")) {
		t.Fatalf("HEAD summary missing %v: %s", err, head)
	}
}
func TestLogCollectJournalDeadlineAndLinkedFileAreUnavailable(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "journalctl")
	os.WriteFile(file, []byte("#!/bin/sh\nexec sleep 2\n"), 0700)
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	parent, release := context.WithCancel(context.Background())
	defer release()
	watchdog := time.AfterFunc(2*time.Second, release)
	defer watchdog.Stop()
	ctx, cancel := context.WithTimeout(parent, 30*time.Millisecond)
	defer cancel()
	started := time.Now()
	_, err := bundleCommand(ctx, "journalctl", "--no-pager")
	if err == nil || time.Since(started) > time.Second {
		t.Fatalf("journal was unbounded: %v", err)
	}
	// The command-level linked-file control must not follow a selected key link.
	addr, closeMaster := startInspectionMaster(t)
	defer closeMaster()
	target := filepath.Join(dir, "private-key")
	link := filepath.Join(dir, "daemon.log")
	os.WriteFile(target, []byte("do-not-copy"), 0600)
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	var out, errout bytes.Buffer
	bundle := filepath.Join(dir, "bundle")
	code := run([]string{"shell", "-master", addr, "-c", "log.collect -out '" + bundle + "' -log-file '" + link + "'"}, &out, &errout)
	if code != 3 {
		t.Fatalf("link certified: exit%d", code)
	}
	// The refused link was never read whole: redaction is not proven, so the
	// manifest names it and carries only fixed diagnostics.
	raw, _ := os.ReadFile(filepath.Join(bundle, "manifest.json"))
	if !strings.Contains(string(raw), `"redaction": "not_proven"`) || !strings.Contains(string(raw), `"file-001.log"`) || strings.Contains(string(raw), "do-not-copy") {
		t.Fatalf("link refusal missing: %s", raw)
	}
	if _, err := os.Stat(filepath.Join(bundle, "file-001.log")); !os.IsNotExist(err) {
		t.Fatal("linked content copied")
	}
}

func TestLogCollectDefaultIncludesEveryTemplateInstanceWithoutAPlainHolder(t *testing.T) {
	dir := t.TempDir()
	stamp := time.Now().UTC().Format(time.RFC3339Nano)
	scripts := map[string]string{
		"systemctl":  "#!/bin/sh\nif [ \"$1\" = list-units ]; then\n printf '%s\\n' 'sw-blockvolume@first.service loaded active running first' 'sw-blockvolume@second.service loaded inactive dead second'\nelse\n printf '%s\\n' 'ExecStart=/bin/daemon --server-id=host-b'\nfi\n",
		"journalctl": "#!/bin/sh\nfor arg in \"$@\"; do\n case \"$arg\" in\n --unit=sw-blockvolume.service) exit 9;;\n --unit=*) printf '%s %s\\n' '" + stamp + "' \"$arg\";;\n esac\ndone\n",
	}
	for name, script := range scripts {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(script), 0700); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	addr, closeMaster := startInspectionMaster(t)
	defer closeMaster()
	bundle := filepath.Join(dir, "bundle")
	var out, errout bytes.Buffer
	code := run([]string{"shell", "-master", addr, "-c", "log.collect -out '" + bundle + "'"}, &out, &errout)
	if code != 3 {
		t.Fatalf("incomplete remote observations result%d %s", code, &errout)
	}
	var combined bytes.Buffer
	for _, name := range []string{"unit-001.log", "unit-002.log", "unit-003.log"} {
		raw, err := os.ReadFile(filepath.Join(bundle, name))
		if err != nil {
			t.Fatalf("missing discovered log%s: %v", name, err)
		}
		combined.Write(raw)
	}
	for _, unit := range []string{"sw-blockmaster.service", "sw-blockvolume@first.service", "sw-blockvolume@second.service"} {
		if !bytes.Contains(combined.Bytes(), []byte(unit)) {
			t.Fatalf("missing default source %s: %s", unit, &combined)
		}
	}
	if bytes.Contains(combined.Bytes(), []byte("--unit=sw-blockvolume.service")) {
		t.Fatal("invented a plain holder unit")
	}
	raw, _ := os.ReadFile(filepath.Join(bundle, "unit-discovery.json"))
	if !json.Valid(raw) {
		t.Fatalf("missing unit discovery inventory: %s", raw)
	}
}

// Model a pathname swapped after the collector's Lstat, before acquisition.
func TestLogCollectChangedSourceCannotBlockAcquisition(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "daemon.log")
	if err := os.WriteFile(path, []byte("old regular file"), 0600); err != nil {
		t.Fatal(err)
	}
	before, err := os.Lstat(path)
	if err != nil || !before.Mode().IsRegular() {
		t.Fatalf("initial source is not regular: %v", err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mkfifo(path, 0600); err != nil {
		t.Fatal(err)
	}
	// This independent release also unblocks the old blocking-open mutant,
	// so its failure is observed rather than hanging the package.
	released := make(chan struct{})
	watchdog := time.AfterFunc(time.Second, func() {
		fd, err := unix.Open(path, unix.O_RDWR|unix.O_NONBLOCK, 0)
		if err == nil {
			unix.Close(fd)
		}
		close(released)
	})
	defer watchdog.Stop()
	started := time.Now()
	f, err := openBundleLog(path)
	if err == nil {
		info, statErr := f.Stat()
		f.Close()
		if statErr != nil {
			t.Fatal(statErr)
		}
		// Unlink/create may immediately reuse the same inode on ext4.
		// SameFile alone is not a type check: production also checks IsRegular.
		if info.Mode().IsRegular() || info.Mode()&os.ModeNamedPipe == 0 {
			t.Fatal("replacement descriptor is not the expected non-regular FIFO")
		}
	}
	if time.Since(started) > 500*time.Millisecond {
		t.Fatal("changed source needed watchdog to release acquisition")
	}
	select {
	case <-released:
		t.Fatal("acquisition reached watchdog")
	default:
	}
}

// A declared unit whose journal output is truncated at its bound, with the
// collection's time budget still live: the credential named past the bound
// is never discovered, so no artifact repeating it is written.
func TestLogCollectTruncatedUnitWithholdsEveryArtifact(t *testing.T) {
	const secret = "truncated-planted-60617"
	dir := t.TempDir()
	stamp := time.Now().UTC().Format(time.RFC3339Nano)
	scripts := map[string]string{
		"systemctl":  "#!/bin/sh\nprintf '%s\n' 'ExecStart=/bin/blockvolume --volume-id=v1'\n",
		"journalctl": "#!/bin/sh\nhead -c 5000000 /dev/zero | tr '\\0' 'x'\nprintf '\\n%s --password=%s\\n' '" + stamp + "' '" + secret + "'\n",
	}
	for name, script := range scripts {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(script), 0700); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	file := filepath.Join(dir, "daemon.log")
	if err := os.WriteFile(file, []byte(time.Now().UTC().Format("2006/01/02 15:04:05.000000")+" opaque "+secret+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	addr, closeMaster := startInspectionMaster(t)
	defer closeMaster()
	bundle := filepath.Join(dir, "bundle")
	var out, errout bytes.Buffer
	code := run([]string{"shell", "-master", addr, "-timeout", "1m", "-c", "log.collect -out '" + bundle + "' -unit 'sw-blockvolume@v1.service' -log-file '" + file + "'"}, &out, &errout)
	if code != 3 || !strings.Contains(out.String(), "redaction not proven") {
		t.Fatalf("exit %d %q %s", code, &out, &errout)
	}
	if n := bundleOccurrences(t, bundle, secret); n != 0 {
		t.Fatalf("%d unredacted occurrences of the credential in the bundle", n)
	}
}

// fakeUnitCommands puts systemctl and journalctl scripts on PATH; journal
// is what journalctl prints.
func fakeUnitCommands(t *testing.T, journal string) {
	t.Helper()
	dir := t.TempDir()
	scripts := map[string]string{
		"systemctl":  "#!/bin/sh\nprintf '%s\\n' 'ExecStart=/bin/blockvolume --volume-id=v1'\n",
		"journalctl": "#!/bin/sh\nprintf '%s\\n' '" + journal + "'\n",
	}
	for name, script := range scripts {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(script), 0700); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

// A declared source the time budget cut (a -unit's commands) may hold a
// credential another artifact repeats: the bundle then holds only its
// manifest, says the redaction is not proven, names the cut sources, and
// no byte of the bundle carries the credential.
func TestLogCollectCutDeclaredSourceWithholdsEveryArtifact(t *testing.T) {
	fakeUnitCommands(t, "-- No entries --")
	addr, closeMaster := startInspectionMaster(t)
	defer closeMaster()
	dir := t.TempDir()
	bundle := filepath.Join(dir, "bundle")
	const secret = "cut-source-planted-77031"
	file := filepath.Join(dir, "daemon.log")
	if err := os.WriteFile(file, []byte(time.Now().UTC().Format("2006/01/02 15:04:05.000000")+" opaque "+secret+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	command := fmt.Sprintf("log.collect -out '%s' -unit 'sw-blockvolume@v1.service' -log-file '%s'", bundle, file)
	var out, errout bytes.Buffer
	code := run([]string{"shell", "-master", addr, "-timeout", "1ns", "-c", command}, &out, &errout)
	if code != 3 || !strings.Contains(out.String(), "incomplete: redaction not proven") || !strings.Contains(out.String(), "unit-001.log") {
		t.Fatalf("exit %d %q %s", code, &out, &errout)
	}
	entries, err := os.ReadDir(bundle)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if e.Name() != "manifest.json" {
			t.Errorf("artifact %s written although redaction is not proven", e.Name())
		}
	}
	if n := bundleOccurrences(t, bundle, secret); n != 0 {
		t.Fatalf("%d unredacted occurrences of the credential in the bundle", n)
	}
}

// A quiet unit (its journal read whole: no records in the window, exit 0)
// is only unavailable: it does not withhold the bundle.
func TestLogCollectQuietUnitIsOnlyUnavailable(t *testing.T) {
	fakeUnitCommands(t, "-- No entries --")
	addr, closeMaster := startInspectionMaster(t)
	defer closeMaster()
	dir := t.TempDir()
	bundle := filepath.Join(dir, "bundle")
	file := filepath.Join(dir, "daemon.log")
	if err := os.WriteFile(file, []byte(time.Now().UTC().Format("2006/01/02 15:04:05.000000")+" local diagnostic\n"), 0600); err != nil {
		t.Fatal(err)
	}
	command := fmt.Sprintf("log.collect -out '%s' -unit 'sw-blockvolume@v1.service' -log-file '%s'", bundle, file)
	var out, errout bytes.Buffer
	code := run([]string{"shell", "-master", addr, "-timeout", "1m", "-c", command}, &out, &errout)
	if code != 3 || strings.Contains(out.String(), "redaction not proven") {
		t.Fatalf("exit %d %q %s", code, &out, &errout)
	}
	if raw, err := os.ReadFile(filepath.Join(bundle, "file-001.log")); err != nil || !bytes.Contains(raw, []byte("local diagnostic")) {
		t.Fatalf("a quiet unit withheld the bundle: %v %q", err, raw)
	}
}

// A selected process whose command line does not show a product program
// has not shown its credentials: a wrapper that has not exec'd yet holds
// another program's arguments. Collecting then must not write a log that
// carries the credential the product process will take.
func TestLogCollectWrapperBeforeExecWithholdsEveryArtifact(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	child := exec.Command("/bin/sh", "-c", `sleep 30; exec "$0" -test.run='^TestLogCollectArgumentHelper$' -- --api-token wrapper-planted-55c1`, exe)
	child.Env = append(os.Environ(), "SWB_LOG_COLLECT_CHILD=1")
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = child.Process.Kill(); _ = child.Wait() }()
	collectUnproven(t, "wrapper-planted-55c1", fmt.Sprintf("-pid %d", child.Process.Pid))
}

// A selected process whose command line reads empty (right after an exec,
// or exited and not yet reaped) shows no credentials either.
func TestLogCollectEmptyCommandLineWithholdsEveryArtifact(t *testing.T) {
	child := exec.Command("/bin/true")
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = child.Wait() }()
	pid := child.Process.Pid
	// Exited, not reaped: the process stays, with an empty command line.
	deadline := time.Now().Add(10 * time.Second)
	for {
		raw, _ := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
		stat, _ := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
		if len(raw) == 0 && bytes.Contains(stat, []byte(") Z ")) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("process %d did not become an unreaped exit: %q", pid, stat)
		}
		time.Sleep(10 * time.Millisecond)
	}
	collectUnproven(t, "empty-planted-8e02", fmt.Sprintf("-pid %d", pid))
}

// A credential a product process takes from its environment (the iSCSI
// CHAP secret, when its flag is absent) is discovered too: a bare repeat of
// it in a collected log is masked.
func TestLogCollectFindsCredentialsInProcessEnvironment(t *testing.T) {
	const secret = "chap-planted-61f0a2"
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	product := filepath.Join(t.TempDir(), "blockvolume")
	if err := os.Symlink(exe, product); err != nil {
		t.Fatal(err)
	}
	child := exec.Command(product, "-test.run=^TestLogCollectArgumentHelper$", "--", "--iscsi-chap-username", "u1")
	child.Env = append(os.Environ(), "SWB_LOG_COLLECT_CHILD=1", "SW_BLOCK_ISCSI_CHAP_SECRET="+secret)
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = child.Process.Kill(); _ = child.Wait() }()
	waitForProcessArg(t, child.Process.Pid, "--iscsi-chap-username")
	addr, closeMaster := startInspectionMaster(t)
	defer closeMaster()
	dir := t.TempDir()
	file := filepath.Join(dir, "daemon.log")
	bundle := filepath.Join(dir, "bundle")
	// An unrelated bracket stays: the environment's JSON punctuation is not
	// a credential.
	os.WriteFile(file, []byte(time.Now().UTC().Format("2006/01/02 15:04:05.000000")+" [INFO] chap "+secret+"\n"), 0600)
	var out, errout bytes.Buffer
	code := run([]string{"shell", "-master", addr, "-server-id", "host-b", "-c", fmt.Sprintf("log.collect -out '%s' -log-file '%s' -pid %d", bundle, file, child.Process.Pid)}, &out, &errout)
	if code != 3 || strings.Contains(out.String(), "redaction not proven") {
		t.Fatalf("exit %d %q %s", code, &out, &errout)
	}
	logged, err := os.ReadFile(filepath.Join(bundle, "file-001.log"))
	if err != nil {
		t.Fatalf("the log was not written: %v", err)
	}
	if !strings.Contains(string(logged), " [INFO] chap ") {
		t.Fatalf("an unrelated bracket was redacted: %q", logged)
	}
	if n := bundleOccurrences(t, bundle, secret); n != 0 {
		t.Fatalf("%d unredacted occurrences of the environment credential in the bundle", n)
	}
	// The environment is read for discovery only: none of it, not even an
	// ordinary entry or a credential's name, reaches the bundle or manifest.
	for _, s := range []string{"SWB_LOG_COLLECT_CHILD", "SW_BLOCK_ISCSI_CHAP_SECRET"} {
		if n := bundleOccurrences(t, bundle, s); n != 0 {
			t.Fatalf("environment content %s written %d times", s, n)
		}
	}
}

// An environment credential too short or too ordinary to mask everywhere
// (short punctuation, short digits, a common word), or not valid UTF-8 (only
// a changed form of it could be learned, while a log shows it escaped),
// cannot be redacted from free text: every artifact is withheld, never the
// credential written. The log shows each value escaped and percent-encoded
// (a raw byte that is not UTF-8 would withhold the log on its own).
func TestLogCollectUnmaskableEnvironmentCredentialWithholdsEveryArtifact(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	product := filepath.Join(t.TempDir(), "blockvolume")
	if err := os.Symlink(exe, product); err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{"#$%", "86420", "true", "chap-\xff\xfe-planted-90b4"} {
		child := exec.Command(product, "-test.run=^TestLogCollectArgumentHelper$", "--", "--iscsi-chap-username", "u1")
		child.Env = append(os.Environ(), "SWB_LOG_COLLECT_CHILD=1", "SW_BLOCK_ISCSI_CHAP_SECRET="+secret)
		if err := child.Start(); err != nil {
			t.Fatal(err)
		}
		waitForProcessArg(t, child.Process.Pid, "--iscsi-chap-username")
		addr, closeMaster := startInspectionMaster(t)
		dir := t.TempDir()
		file := filepath.Join(dir, "daemon.log")
		bundle := filepath.Join(dir, "bundle")
		quoted := strconv.QuoteToASCII(secret)
		os.WriteFile(file, []byte(time.Now().UTC().Format("2006/01/02 15:04:05.000000")+" chap="+quoted+" again "+quoted+" url "+url.QueryEscape(secret)+"\n"), 0600)
		var out, errout bytes.Buffer
		code := run([]string{"shell", "-master", addr, "-server-id", "host-b", "-c", fmt.Sprintf("log.collect -out '%s' -log-file '%s' -pid %d", bundle, file, child.Process.Pid)}, &out, &errout)
		closeMaster()
		_ = child.Process.Kill()
		_ = child.Wait()
		if code != 3 || !strings.Contains(out.String(), "redaction not proven") {
			t.Fatalf("%q: exit %d %q %s", secret, code, &out, &errout)
		}
		entries, err := os.ReadDir(bundle)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if e.Name() != "manifest.json" {
				t.Errorf("%q: artifact %s written although the credential cannot be masked", secret, e.Name())
			}
		}
	}
}

// A refused environment credential is named to the operator on stderr, never
// in the bundle: the name is quoted and redacted like the skipped list, so a
// name that holds another entry's credential shows only the marker.
func TestLogCollectNamesAnUnmaskableEnvironmentCredentialOnStderr(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	product := filepath.Join(t.TempDir(), "blockvolume")
	if err := os.Symlink(exe, product); err != nil {
		t.Fatal(err)
	}
	const token, wide = "Zq9planted7731value", "p\u00e4ssw\u00f6rd-S3cr3t9"
	nested := "SW_BLOCK_" + token + "_SECRET"
	child := exec.Command(product, "-test.run=^TestLogCollectArgumentHelper$", "--", "--iscsi-chap-username", "u1")
	child.Env = append(os.Environ(), "SWB_LOG_COLLECT_CHILD=1", "SW_BLOCK_ISCSI_CHAP_SECRET=true",
		"SW_BLOCK_TOKEN="+token, nested+"=86420", "SW_BLOCK_CHAP_PASSWORD=chap-\xff-planted",
		"SW_BLOCK_API_TOKEN="+wide, "SW_BLOCK_"+wide+"_SECRET=1")
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	waitForProcessArg(t, child.Process.Pid, "--iscsi-chap-username")
	addr, closeMaster := startInspectionMaster(t)
	dir := t.TempDir()
	bundle := filepath.Join(dir, "bundle")
	var out, errout bytes.Buffer
	code := run([]string{"shell", "-master", addr, "-server-id", "host-b", "-c", fmt.Sprintf("log.collect -out '%s' -pid %d", bundle, child.Process.Pid)}, &out, &errout)
	closeMaster()
	_ = child.Process.Kill()
	_ = child.Wait()
	if code != 3 || !strings.Contains(out.String(), "redaction not proven") {
		t.Fatalf("exit %d %q %s", code, &out, &errout)
	}
	stderr := errout.String()
	pid := strconv.Itoa(child.Process.Pid)
	for _, want := range []string{
		"process " + pid + `: environment entry "SW_BLOCK_ISCSI_CHAP_SECRET" cannot be masked`,
		"process " + pid + `: environment entry "SW_BLOCK_` + bundleRedacted + `_SECRET" cannot be masked`,
		"process " + pid + `: environment entry "SW_BLOCK_CHAP_PASSWORD" cannot be masked`,
	} {
		if !strings.Contains(stderr, want) {
			t.Errorf("stderr lacks %q:\n%s", want, stderr)
		}
	}
	// Both nested names, the ASCII one and the one whose value is not ASCII,
	// show only the marker: a name is redacted before it is quoted.
	if n := strings.Count(stderr, `environment entry "SW_BLOCK_`+bundleRedacted+`_SECRET" cannot be masked`); n != 2 {
		t.Errorf("%d nested names redacted, want 2:\n%s", n, stderr)
	}
	for _, leak := range []string{token, "86420", "S3cr3t9", "planted"} {
		if strings.Contains(stderr, leak) {
			t.Errorf("stderr holds %q:\n%s", leak, stderr)
		}
	}
	entries, err := os.ReadDir(bundle)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		data, err := os.ReadFile(filepath.Join(bundle, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		for _, leak := range []string{"SW_BLOCK_ISCSI_CHAP_SECRET", "SW_BLOCK_CHAP_PASSWORD", "SW_BLOCK_TOKEN", "SW_BLOCK_API_TOKEN", token, "86420", "planted", "S3cr3t9"} {
			if strings.Contains(string(data), leak) {
				t.Errorf("%s holds %q", e.Name(), leak)
			}
		}
	}
}

// Environment credentials whose JSON exceeds the source bound (each '<' is
// written as six bytes) are not discovered whole: that source is unproven
// and the manifest is still written, marked not proven.
func TestLogCollectOversizedEnvironmentCredentialsAreUnproven(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	product := filepath.Join(t.TempDir(), "blockvolume")
	if err := os.Symlink(exe, product); err != nil {
		t.Fatal(err)
	}
	child := exec.Command(product, "-test.run=^TestLogCollectArgumentHelper$", "--", "--iscsi-chap-username", "u1")
	child.Env = append(os.Environ(), "SWB_LOG_COLLECT_CHILD=1")
	for i := 1; i <= 8; i++ {
		child.Env = append(child.Env, fmt.Sprintf("SW_BLOCK_TOKEN_%d=%s", i, strings.Repeat("<", 100<<10)))
	}
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = child.Process.Kill(); _ = child.Wait() }()
	waitForProcessArg(t, child.Process.Pid, "--iscsi-chap-username")
	collectUnproven(t, "oversized-env-planted-7c11", fmt.Sprintf("-pid %d", child.Process.Pid))
}

// A selected process that is gone cannot show its credentials, while its
// earlier logs may still carry them: the source is unproven.
func TestLogCollectGonePIDWithholdsEveryArtifact(t *testing.T) {
	collectUnproven(t, "gone-planted-3b9d", "-pid 999999999")
}
