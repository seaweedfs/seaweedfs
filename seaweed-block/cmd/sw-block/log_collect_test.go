package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestLogCollectPlantedSecretsNeverLeaveTheBundle(t *testing.T) {
	addr, closeMaster := startInspectionMaster(t)
	defer closeMaster()
	dir := t.TempDir()
	input := filepath.Join(dir, "daemon.log")
	stamp := time.Now().UTC().Format("2006/01/02 15:04:05.000000")
	const token = "planted-token-7c88293bd9"
	const private = "planted-private-key-5e700b96"
	const auth = "authorization-planted-2b1176e08"
	const password = "url-password-planted-1ce197ac"
	const signing = "signing-key-planted-37cfe8cb"
	log := fmt.Sprintf("%s safe diagnostic claim_id=claim-for-support\n%s api_token=%s\n%s replayed opaque %s\n%s -----BEGIN PRIVATE KEY-----\n%s\n-----END PRIVATE KEY-----\n", stamp, stamp, token, stamp, token, stamp, private)
	log += fmt.Sprintf("%s Authorization: Bearer %s\n%s fetch http://support:%s@localhost/metrics\n%s repeated opaque %s\n", stamp, auth, stamp, password, stamp, password)
	log += fmt.Sprintf("%s -jwt.signing.key=%s\n%s opaque signing value %s\n", stamp, signing, stamp, signing)
	if err := os.WriteFile(input, []byte(log), 0600); err != nil {
		t.Fatal(err)
	}
	outDir := filepath.Join(dir, "bundle")
	var out, errout bytes.Buffer
	code := run([]string{"shell", "-master", addr, "-server-id", "host-b", "-c", fmt.Sprintf("log.collect -out '%s' -log-file '%s' -since 15m -o json", filepath.ToSlash(outDir), filepath.ToSlash(input))}, &out, &errout)
	if code != 0 && code != 3 {
		t.Fatalf("collect exit%d: %s %s", code, &out, &errout)
	}
	var result map[string]any
	if json.Unmarshal(out.Bytes(), &result) != nil || result["bundle_written"] != true {
		t.Fatalf("invalid collection result: %s", &out)
	}
	var combined bytes.Buffer
	entries := 0
	err := filepath.WalkDir(outDir, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		entries++
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		combined.Write(b)
		return nil
	})
	if err != nil || entries < 2 {
		t.Fatalf("missing real bundle: entries%d err%v", entries, err)
	}
	combined.Write(out.Bytes())
	combined.Write(errout.Bytes())
	for _, secret := range []string{token, private, auth, password, signing} {
		if bytes.Contains(combined.Bytes(), []byte(secret)) {
			t.Fatalf("planted secret left collection: %q", secret)
		}
	}
	for _, safe := range []string{"safe diagnostic", "claim-for-support", "REDACTED"} {
		if !strings.Contains(combined.String(), safe) {
			t.Fatalf("lost useful evidence %q", safe)
		}
	}
	raw, _ := os.ReadFile(input)
	if string(raw) != log {
		t.Fatal("collector changed source log")
	}
}

func TestLogCollectIncludesStatusAndReportsUnavailableSources(t *testing.T) {
	addr, closeMaster := startInspectionMaster(t)
	defer closeMaster()
	const secret = "status-planted-credential-8b942d"
	holder := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/status":
			fmt.Fprintf(w, `{"VolumeID":"v1","ReplicaID":"r2","Epoch":2,"FrontendPrimaryReady":true,"Version":"test-rev","api_token":%q}`, secret)
		case "/status/durable":
			fmt.Fprintf(w, `{"ProcessID":"test-process","Volumes":[],"claim_id":"support-claim","credentials":{"password":%q}}`, secret)
		case "/status/nvme":
			fmt.Fprint(w, `{"connected":true}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer holder.Close()
	dir := t.TempDir()
	file := filepath.Join(dir, "daemon.log")
	os.WriteFile(file, []byte(time.Now().UTC().Format("2006/01/02 15:04:05.000000")+" diagnostic\n"), 0600)
	bundle := filepath.Join(dir, "bundle")
	var out, errout bytes.Buffer
	code := run([]string{"shell", "-master", addr, "-server-id", "host-b", "-status-addr", holder.URL, "-c", fmt.Sprintf("log.collect -out '%s' -log-file '%s'", filepath.ToSlash(bundle), filepath.ToSlash(file))}, &out, &errout)
	if code != 3 {
		t.Fatalf("missing filer/start flags must be incomplete: exit%d %s", code, &errout)
	}
	for _, name := range []string{"versions.json", "cluster.json", "cluster-check.json", "volume-001-status.json", "volume-001-durable.json", "volume-001-nvme.json", "manifest.json"} {
		raw, err := os.ReadFile(filepath.Join(bundle, name))
		if err != nil {
			t.Fatalf("missing %s: %v", name, err)
		}
		var value any
		if json.Unmarshal(raw, &value) != nil {
			t.Fatalf("invalid JSON %s: %s", name, raw)
		}
		if bytes.Contains(raw, []byte(secret)) {
			t.Fatalf("status secret escaped in %s", name)
		}
	}
	raw, _ := os.ReadFile(filepath.Join(bundle, "volume-001-durable.json"))
	if !bytes.Contains(raw, []byte("support-claim")) {
		t.Fatal("lost claim identifier")
	}
	var m struct {
		Artifacts []struct{ Name, State, Error string }
	}
	raw, _ = os.ReadFile(filepath.Join(bundle, "manifest.json"))
	json.Unmarshal(raw, &m)
	found := map[string]bool{}
	for _, a := range m.Artifacts {
		if a.State == "unavailable" {
			found[a.Name] = a.Error != ""
		}
	}
	for _, name := range []string{"volume-001-head.json", "startup-flags.json"} {
		if !found[name] {
			t.Fatalf("missing explicit incomplete source %s", name)
		}
	}
}

func TestLogCollectUsesTheWindowAndRefusesExistingOutput(t *testing.T) {
	addr, closeMaster := startInspectionMaster(t)
	defer closeMaster()
	dir := t.TempDir()
	input := filepath.Join(dir, "events.log")
	now := time.Now().UTC()
	text := now.Add(-time.Hour).Format("2006/01/02 15:04:05.000000") + " old record\nold continuation\n" + now.Format("2006/01/02 15:04:05.000000") + " recent record\nrecent continuation\n" + now.Add(time.Hour).Format(time.RFC3339Nano) + " future record\n"
	os.WriteFile(input, []byte(text), 0600)
	bundle := filepath.Join(dir, "bundle")
	args := []string{"shell", "-master", addr, "-c", fmt.Sprintf("log.collect -out '%s' -log-file '%s' -since 1m", filepath.ToSlash(bundle), filepath.ToSlash(input))}
	var out, errout bytes.Buffer
	if code := run(args, &out, &errout); code != 3 {
		t.Fatalf("partial bundle exit%d %s", code, &errout)
	}
	raw, err := os.ReadFile(filepath.Join(bundle, "file-001.log"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(raw, []byte("recent record\nrecent continuation")) || bytes.Contains(raw, []byte("old record")) || bytes.Contains(raw, []byte("future record")) {
		t.Fatalf("wrong window: %s", raw)
	}
	before, _ := os.ReadFile(filepath.Join(bundle, "manifest.json"))
	if code := run(args, &out, &errout); code != 2 {
		t.Fatalf("existing output replaced: exit%d", code)
	}
	after, _ := os.ReadFile(filepath.Join(bundle, "manifest.json"))
	if !bytes.Equal(before, after) {
		t.Fatal("existing bundle changed")
	}
}

func TestLogCollectReportsUnreadableAndUnboundedInputs(t *testing.T) {
	addr, closeMaster := startInspectionMaster(t)
	defer closeMaster()
	for _, kind := range []string{"missing", "oversized", "unparseable", "binary"} {
		t.Run(kind, func(t *testing.T) {
			dir := t.TempDir()
			input := filepath.Join(dir, "daemon.log")
			bundle := filepath.Join(dir, "bundle")
			var data []byte
			switch kind {
			case "oversized":
				data = bytes.Repeat([]byte("x"), (4<<20)+1)
			case "unparseable":
				data = []byte("no timestamp and token=do-not-copy-this\n")
			case "binary":
				data = []byte{0xff, 0xfe, 0, 1}
			}
			if kind != "missing" {
				if err := os.WriteFile(input, data, 0600); err != nil {
					t.Fatal(err)
				}
			}
			var out, errout bytes.Buffer
			code := run([]string{"shell", "-master", addr, "-c", fmt.Sprintf("log.collect -out '%s' -log-file '%s'", filepath.ToSlash(bundle), filepath.ToSlash(input))}, &out, &errout)
			if code != 3 {
				t.Fatalf("source failure became success: exit%d %s", code, &errout)
			}
			raw, err := os.ReadFile(filepath.Join(bundle, "manifest.json"))
			if err != nil {
				t.Fatal(err)
			}
			var m struct {
				Artifacts []struct{ Name, State, Error string }
			}
			if json.Unmarshal(raw, &m) != nil {
				t.Fatal("manifest is not JSON")
			}
			found := false
			for _, a := range m.Artifacts {
				if a.Name == "file-001.log" {
					found = a.State == "unavailable" && a.Error != ""
				}
			}
			if !found {
				t.Fatal("unavailable source disappeared")
			}
			if _, err := os.Stat(filepath.Join(bundle, "file-001.log")); !os.IsNotExist(err) {
				t.Fatal("unsafe source was copied")
			}
		})
	}
}
func TestLogCollectInvalidArgumentsNeverEchoSecretValues(t *testing.T) {
	for _, args := range []string{"-unit 'bad;api_token=planted-value'", "-pid 'password=planted-value'", "-since planted-value", "-unknown planted-value"} {
		var out, errout bytes.Buffer
		code := run([]string{"shell", "-master", "127.0.0.1:1", "-c", "log.collect -out unused " + args}, &out, &errout)
		if code != 2 || strings.Contains(out.String()+errout.String(), "planted-value") {
			t.Fatalf("invalid input leaked: exit%d %s %s", code, &out, &errout)
		}
	}
}

func TestLogCollectKeepsLocalLogsWhenTheMasterDoesNotAnswer(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	var release sync.Once
	releaseFixture := func() { release.Do(func() { close(done); _ = ln.Close() }) }
	defer releaseFixture()
	watchdog := time.AfterFunc(2*time.Second, releaseFixture)
	defer watchdog.Stop()
	defer ln.Close()
	exited := make(chan struct{})
	defer func() { releaseFixture(); <-exited }()
	go func() {
		defer close(exited)
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		<-done
	}()
	dir := t.TempDir()
	file := filepath.Join(dir, "daemon.log")
	bundle := filepath.Join(dir, "bundle")
	os.WriteFile(file, []byte(time.Now().UTC().Format("2006/01/02 15:04:05.000000")+" local diagnostic\n"), 0600)
	var out, errout bytes.Buffer
	started := time.Now()
	code := run([]string{"shell", "-master", ln.Addr().String(), "-timeout", "50ms", "-c", fmt.Sprintf("log.collect -out '%s' -log-file '%s'", filepath.ToSlash(bundle), filepath.ToSlash(file))}, &out, &errout)
	if time.Since(started) > time.Second {
		t.Fatal("collection needed the independent fixture watchdog")
	}
	if code != 3 {
		t.Fatalf("stalled master result%d %s", code, &errout)
	}
	raw, err := os.ReadFile(filepath.Join(bundle, "file-001.log"))
	if err != nil || !bytes.Contains(raw, []byte("local diagnostic")) {
		t.Fatalf("master failure lost local logs: %v %s", err, raw)
	}
}

func TestLogCollectKeepsOrdinaryWordsAndGenerationsWhileRedactingTokens(t *testing.T) {
	addr, closeMaster := startInspectionMaster(t)
	defer closeMaster()
	dir := t.TempDir()
	file := filepath.Join(dir, "daemon.log")
	bundle := filepath.Join(dir, "bundle")
	stamp := time.Now().UTC().Format("2006/01/02 15:04:05.000000")
	const secret = "7e0adc2391fa44d09d6f0a77b8c2f196"
	text := fmt.Sprintf("%s lease token is stale for volume v1 / deletion tokens=2 gen=12->13 / this is fine\n%s token=%s\n%s opaque %s\n", stamp, stamp, secret, stamp, secret)
	text += stamp + " lease token unavailable / status remains unavailable\n"
	os.WriteFile(file, []byte(text), 0600)
	var out, errout bytes.Buffer
	code := run([]string{"shell", "-master", addr, "-c", fmt.Sprintf("log.collect -out '%s' -log-file '%s'", filepath.ToSlash(bundle), filepath.ToSlash(file))}, &out, &errout)
	if code != 3 {
		t.Fatalf("exit%d %s", code, &errout)
	}
	raw, err := os.ReadFile(filepath.Join(bundle, "file-001.log"))
	if err != nil {
		t.Fatal(err)
	}
	for _, safe := range []string{stamp, "this is fine", "gen=12->13", "status remains unavailable"} {
		if !bytes.Contains(raw, []byte(safe)) {
			t.Fatalf("ordinary evidence %q destroyed: %s", safe, raw)
		}
	}
	if bytes.Contains(raw, []byte(secret)) {
		t.Fatalf("planted token escaped: %s", raw)
	}
}

// Each case teaches the collector exactly one credential, without another
// format accidentally supplying its value to discovery.
func TestLogCollectRecognizedCredentialFormsNeverLeaveTheBundle(t *testing.T) {
	cases := []struct{ name, record, status, secret string }{
		{"short flag", `--password pw6abc`, "", "pw6abc"},
		{"embedded authorization", `{"Authorization":"Bearer embed-auth-376123"}`, "", "embed-auth-376123"},
		{"structured authorization", "diagnostic", `{"Authorization":"Basic structured-auth-82791"}`, "structured-auth-82791"},
		{"equals argv", "diagnostic", `["daemon","--password=multi word credential-82731"]`, "multi word credential-82731"},
		{"incomplete quoted", `password="incomplete credential-93812`, "", "incomplete credential-93812"},
		{"incomplete escape", `password="incomplete escaped-371982\`, "", "incomplete escaped-371982"},
		{"escaped pem", `{"message":"-----BEGIN PRIVATE KEY-----\nbody-planted-894123\n-----END PRIVATE KEY-----"}`, "", "body-planted-894123"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			addr, closeMaster := startInspectionMaster(t)
			defer closeMaster()
			holder := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.status != "" {
					fmt.Fprint(w, tc.status)
				} else {
					fmt.Fprint(w, `{}`)
				}
			}))
			defer holder.Close()
			dir := t.TempDir()
			file := filepath.Join(dir, "daemon.log")
			bundle := filepath.Join(dir, "bundle")
			stamp := time.Now().UTC().Format("2006/01/02 15:04:05.000000")
			text := stamp + " " + tc.record + "\n" + stamp + " opaque repeat " + tc.secret + "\n"
			if err := os.WriteFile(file, []byte(text), 0600); err != nil {
				t.Fatal(err)
			}
			var out, errout bytes.Buffer
			code := run([]string{"shell", "-master", addr, "-server-id", "host-b", "-status-addr", holder.URL, "-c", fmt.Sprintf("log.collect -out '%s' -log-file '%s'", filepath.ToSlash(bundle), filepath.ToSlash(file))}, &out, &errout)
			if code != 3 {
				t.Fatalf("exit%d %s", code, &errout)
			}
			count := 0
			err := filepath.WalkDir(bundle, func(p string, e os.DirEntry, err error) error {
				if err != nil {
					return err
				}
				if e.IsDir() {
					return nil
				}
				count++
				raw, err := os.ReadFile(p)
				if err != nil {
					return err
				}
				if bytes.Contains(raw, []byte(tc.secret)) {
					t.Errorf("credential survived in %s", e.Name())
				}
				return nil
			})
			if err != nil || count < 2 {
				t.Fatalf("missing bundle: %d %v", count, err)
			}
			if strings.Contains(out.String()+errout.String(), tc.secret) {
				t.Fatal("credential escaped command output")
			}
		})
	}
}

func TestLogCollectPreservesExactLargeJSONNumbers(t *testing.T) {
	addr, closeMaster := startInspectionMaster(t)
	defer closeMaster()
	holder := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"generation":18446744073709551615,"position":9007199254740993,"token":"number-test-credential"}`)
	}))
	defer holder.Close()
	dir := t.TempDir()
	file := filepath.Join(dir, "daemon.log")
	bundle := filepath.Join(dir, "bundle")
	os.WriteFile(file, []byte(time.Now().UTC().Format("2006/01/02 15:04:05.000000")+" safe\n"), 0600)
	var out, errout bytes.Buffer
	code := run([]string{"shell", "-master", addr, "-server-id", "host-b", "-status-addr", holder.URL, "-c", fmt.Sprintf("log.collect -out '%s' -log-file '%s'", filepath.ToSlash(bundle), filepath.ToSlash(file))}, &out, &errout)
	if code != 3 {
		t.Fatalf("exit%d %s", code, &errout)
	}
	raw, err := os.ReadFile(filepath.Join(bundle, "volume-001-status.json"))
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		Generation uint64
		Position   uint64
		Token      string
	}
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	if got.Generation != 18446744073709551615 || got.Position != 9007199254740993 || got.Token != "[REDACTED]" {
		t.Fatalf("changed numeric evidence: %s", raw)
	}
}

func TestLogCollectRefusesExhaustedCredentialDiscovery(t *testing.T) {
	addr, closeMaster := startInspectionMaster(t)
	defer closeMaster()
	dir := t.TempDir()
	file := filepath.Join(dir, "daemon.log")
	bundle := filepath.Join(dir, "bundle")
	stamp := time.Now().UTC().Format("2006/01/02 15:04:05.000000")
	text := strings.Repeat(stamp+" token=repeat\n", 4097) + stamp + " token=last-planted-73821\n" + stamp + " opaque last-planted-73821\n"
	os.WriteFile(file, []byte(text), 0600)
	var out, errout bytes.Buffer
	code := run([]string{"shell", "-master", addr, "-c", fmt.Sprintf("log.collect -out '%s' -log-file '%s'", filepath.ToSlash(bundle), filepath.ToSlash(file))}, &out, &errout)
	if code != 1 {
		t.Fatalf("incomplete credential discovery wrote a bundle: exit%d", code)
	}
	if _, err := os.Stat(bundle); !os.IsNotExist(err) {
		t.Fatal("discovery overflow wrote output")
	}
}

func TestLogCollectDiscoversCredentialsBeforeTheTimeWindow(t *testing.T) {
	addr, closeMaster := startInspectionMaster(t)
	defer closeMaster()
	dir := t.TempDir()
	file := filepath.Join(dir, "daemon.log")
	bundle := filepath.Join(dir, "bundle")
	now := time.Now().UTC()
	stamp := now.Format("2006/01/02 15:04:05.000000")
	old := now.Add(-time.Hour).Format("2006/01/02 15:04:05.000000")
	const secret = "window-body-923817"
	text := old + " -----BEGIN PRIVATE KEY-----\n" + stamp + " " + secret + "\n" + stamp + " -----END PRIVATE KEY-----\n" + stamp + " opaque " + secret + "\n" + old + " old diagnostic\n"
	os.WriteFile(file, []byte(text), 0600)
	var out, errout bytes.Buffer
	code := run([]string{"shell", "-master", addr, "-c", fmt.Sprintf("log.collect -out '%s' -log-file '%s' -since 1m", filepath.ToSlash(bundle), filepath.ToSlash(file))}, &out, &errout)
	if code != 3 {
		t.Fatalf("exit%d %s", code, &errout)
	}
	raw, err := os.ReadFile(filepath.Join(bundle, "file-001.log"))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte(secret)) || bytes.Contains(raw, []byte("old diagnostic")) {
		t.Fatal("window leaked key body or retained an old record")
	}
}

func TestLogCollectDiscoversCredentialsInSourcesBeyondTheArtifactBudget(t *testing.T) {
	addr, closeMaster := startInspectionMaster(t)
	defer closeMaster()
	dir := t.TempDir()
	bundle := filepath.Join(dir, "bundle")
	stamp := time.Now().UTC().Format("2006/01/02 15:04:05.000000")
	const secret = "budget-planted-381927"
	line := stamp + " " + strings.Repeat(" ", 65500) + "\n"
	text := stamp + " opaque " + secret + "\n" + strings.Repeat(line, 63)
	text += strings.Repeat(" ", (4<<20)-len(text)-1) + "\n"
	command := fmt.Sprintf("log.collect -out '%s'", filepath.ToSlash(bundle))
	for i := 0; i < 8; i++ {
		file := filepath.Join(dir, fmt.Sprintf("log%d", i))
		if err := os.WriteFile(file, []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
		command += fmt.Sprintf(" -log-file '%s'", filepath.ToSlash(file))
	}
	file := filepath.Join(dir, "flags.log")
	os.WriteFile(file, []byte(stamp+" --password="+secret+"\n"), 0600)
	command += fmt.Sprintf(" -log-file '%s'", filepath.ToSlash(file))
	var out, errout bytes.Buffer
	code := run([]string{"shell", "-master", addr, "-timeout", "1m", "-c", command}, &out, &errout)
	if code != 3 {
		t.Fatalf("exit%d %s", code, &errout)
	}
	raw, err := os.ReadFile(filepath.Join(bundle, "file-001.log"))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte(secret)) {
		t.Fatal("discarding later source lost credential discovery")
	}
	if _, err := os.Stat(filepath.Join(bundle, "file-009.log")); !os.IsNotExist(err) {
		t.Fatal("artifact byte limit was not preserved")
	}
}

type logCollectCountedInventory struct {
	inspectionControlServer
	reads atomic.Int32
}

func (s *logCollectCountedInventory) GetClusterStatus(ctx context.Context, q *control.GetClusterStatusRequest) (*control.ClusterStatusResponse, error) {
	s.reads.Add(1)
	return s.inspectionControlServer.GetClusterStatus(ctx, q)
}
func TestLogCollectUsesOneInventoryForChecksAndVolumeArtifacts(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	counted := &logCollectCountedInventory{}
	control.RegisterClusterEvidenceServiceServer(server, counted)
	control.RegisterWorkspaceServiceServer(server, counted)
	go server.Serve(ln)
	defer server.Stop()
	defer ln.Close()
	dir := t.TempDir()
	file := filepath.Join(dir, "daemon.log")
	bundle := filepath.Join(dir, "bundle")
	os.WriteFile(file, []byte(time.Now().UTC().Format("2006/01/02 15:04:05.000000")+" safe\n"), 0600)
	var out, errout bytes.Buffer
	code := run([]string{"shell", "-master", ln.Addr().String(), "-c", fmt.Sprintf("log.collect -out '%s' -log-file '%s'", filepath.ToSlash(bundle), filepath.ToSlash(file))}, &out, &errout)
	if code != 3 {
		t.Fatalf("exit%d %s", code, &errout)
	}
	if counted.reads.Load() != 1 {
		t.Fatalf("bundle used %d inventories", counted.reads.Load())
	}
	for _, name := range []string{"cluster.json", "cluster-check.json"} {
		raw, err := os.ReadFile(filepath.Join(bundle, name))
		if err != nil || !json.Valid(raw) {
			t.Fatalf("missing inventory/check artifact %s: %v", name, err)
		}
	}
}

// A time budget spent before the declared log files are read never cuts
// their credential discovery: a credential one file names (a flag) is
// redacted where another file repeats it.
func TestLogCollectSpentBudgetStillDiscoversEveryLogFile(t *testing.T) {
	addr, closeMaster := startInspectionMaster(t)
	defer closeMaster()
	dir := t.TempDir()
	bundle := filepath.Join(dir, "bundle")
	stamp := time.Now().UTC().Format("2006/01/02 15:04:05.000000")
	const secret = "spent-budget-planted-55120"
	opaque := filepath.Join(dir, "opaque.log")
	flags := filepath.Join(dir, "flags.log")
	if err := os.WriteFile(opaque, []byte(stamp+" opaque "+secret+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(flags, []byte(stamp+" --password="+secret+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	command := fmt.Sprintf("log.collect -out '%s' -log-file '%s' -log-file '%s'", filepath.ToSlash(bundle), filepath.ToSlash(opaque), filepath.ToSlash(flags))
	var out, errout bytes.Buffer
	code := run([]string{"shell", "-master", addr, "-timeout", "1ns", "-c", command}, &out, &errout)
	if code != 3 {
		t.Fatalf("exit %d %s %s", code, &out, &errout)
	}
	raw, err := os.ReadFile(filepath.Join(bundle, "file-001.log"))
	if err != nil || !bytes.Contains(raw, []byte("opaque")) {
		t.Fatalf("the first log file was not collected: %v %q", err, raw)
	}
	if n := bundleOccurrences(t, bundle, secret); n != 0 {
		t.Fatalf("%d unredacted occurrences of the credential in the bundle", n)
	}
}

// bundleOccurrences counts secret over every byte of every file in the bundle.
func bundleOccurrences(t *testing.T, bundle, secret string) int {
	t.Helper()
	n := 0
	err := filepath.WalkDir(bundle, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		raw, err := os.ReadFile(p)
		n += bytes.Count(raw, []byte(secret))
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// collectUnproven runs log.collect over a small opaque log that repeats
// secret and the given extra arguments, and checks the bundle holds only its
// manifest, marked not proven, and no byte carrying secret.
func collectUnproven(t *testing.T, secret string, extra string) (stdout string) {
	t.Helper()
	addr, closeMaster := startInspectionMaster(t)
	defer closeMaster()
	dir := t.TempDir()
	bundle := filepath.Join(dir, "bundle")
	opaque := filepath.Join(dir, "opaque.log")
	if err := os.WriteFile(opaque, []byte(time.Now().UTC().Format("2006/01/02 15:04:05.000000")+" opaque "+secret+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	extra = strings.ReplaceAll(extra, "DIR", filepath.ToSlash(dir))
	command := fmt.Sprintf("log.collect -out '%s' -log-file '%s' %s", filepath.ToSlash(bundle), filepath.ToSlash(opaque), extra)
	var out, errout bytes.Buffer
	code := run([]string{"shell", "-master", addr, "-timeout", "1m", "-c", command}, &out, &errout)
	if code != 3 || !strings.Contains(out.String(), "redaction not proven") {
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
	return out.String()
}

// A declared log file over its 4 MiB bound is the only source naming a
// credential another file repeats: it is never read whole, so nothing is written.
func TestLogCollectOversizedDeclaredFileWithholdsEveryArtifact(t *testing.T) {
	const secret = "oversized-planted-31744"
	dir := t.TempDir()
	big := filepath.Join(dir, "flags.log")
	stamp := time.Now().UTC().Format("2006/01/02 15:04:05.000000")
	if err := os.WriteFile(big, []byte(stamp+" --password="+secret+"\n"+strings.Repeat("x", 5<<20)+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	collectUnproven(t, secret, fmt.Sprintf("-log-file '%s'", filepath.ToSlash(big)))
}

// A declared log file that is not text is refused before discovery: its
// discovery did not complete.
func TestLogCollectRefusedDeclaredFileWithholdsEveryArtifact(t *testing.T) {
	dir := t.TempDir()
	bad := filepath.Join(dir, "binary.log")
	if err := os.WriteFile(bad, []byte{0xff, 0xfe, 0x00, '\n'}, 0600); err != nil {
		t.Fatal(err)
	}
	collectUnproven(t, "refused-planted-90215", fmt.Sprintf("-log-file '%s'", filepath.ToSlash(bad)))
}

// A declared log file that does not exist holds nothing to discover: it is
// unavailable, and the others are still written, redacted.
func TestLogCollectMissingDeclaredFileIsOnlyUnavailable(t *testing.T) {
	addr, closeMaster := startInspectionMaster(t)
	defer closeMaster()
	dir := t.TempDir()
	bundle := filepath.Join(dir, "bundle")
	file := filepath.Join(dir, "daemon.log")
	if err := os.WriteFile(file, []byte(time.Now().UTC().Format("2006/01/02 15:04:05.000000")+" local diagnostic\n"), 0600); err != nil {
		t.Fatal(err)
	}
	command := fmt.Sprintf("log.collect -out '%s' -log-file '%s' -log-file '%s'", filepath.ToSlash(bundle), filepath.ToSlash(file), filepath.ToSlash(filepath.Join(dir, "no-such.log")))
	var out, errout bytes.Buffer
	code := run([]string{"shell", "-master", addr, "-timeout", "1m", "-c", command}, &out, &errout)
	if code != 3 || strings.Contains(out.String(), "redaction not proven") {
		t.Fatalf("exit %d %q %s", code, &out, &errout)
	}
	if raw, err := os.ReadFile(filepath.Join(bundle, "file-001.log")); err != nil || !bytes.Contains(raw, []byte("local diagnostic")) {
		t.Fatalf("the readable log was not written: %v %q", err, raw)
	}
}

// A declared process whose arguments cannot be read leaves its discovery
// incomplete (off Linux they cannot be read at all; on Linux see
// TestLogCollectGonePIDWithholdsEveryArtifact).
func TestLogCollectUnreadablePIDWithholdsEveryArtifact(t *testing.T) {
	if runtime.GOOS == "linux" {
		t.Skip("off Linux a process's arguments cannot be read")
	}
	collectUnproven(t, "pid-planted-41102", "-pid 1")
}

// The names printed for skipped sources are sanitized like the manifest: a
// credential equal to a generated name is not printed.
func TestLogCollectSkippedNamesArePrintedSanitized(t *testing.T) {
	dir := t.TempDir()
	flags := filepath.Join(dir, "flags.log")
	stamp := time.Now().UTC().Format("2006/01/02 15:04:05.000000")
	if err := os.WriteFile(flags, []byte(stamp+" --password=file-003.log\n"), 0600); err != nil {
		t.Fatal(err)
	}
	bad := filepath.Join(dir, "binary.log") // refused before discovery: file-003.log is skipped
	if err := os.WriteFile(bad, []byte{0xff, 0xfe, 0x00, '\n'}, 0600); err != nil {
		t.Fatal(err)
	}
	out := collectUnproven(t, "label-planted-27719", fmt.Sprintf("-log-file '%s' -log-file '%s'", filepath.ToSlash(flags), filepath.ToSlash(bad)))
	if strings.Contains(out, "file-003.log") {
		t.Fatalf("a known credential was printed as a skipped name: %q", out)
	}
}

// Unproven redaction replaces every free-form error in the manifest, also
// on entries that hold no data.
func TestLogCollectUnprovenManifestKeepsOnlyFixedErrors(t *testing.T) {
	const secret = "error-planted-58810"
	b := logBundle{Version: 1}
	b.add("cluster.json", nil, errors.New("request failed: "+secret))
	b.unproven("file-001.log")
	bundle := filepath.Join(t.TempDir(), "bundle")
	if err := b.write(bundle); err != nil {
		t.Fatal(err)
	}
	if n := bundleOccurrences(t, bundle, secret); n != 0 {
		t.Fatalf("%d occurrences of a free-form error in the unproven manifest", n)
	}
}

// A known credential used as a JSON object key is redacted too, and the
// output stays valid JSON.
func TestLogCollectRedactsKnownCredentialsInJSONKeys(t *testing.T) {
	const secret = "key-planted-77031"
	r := &bundleRedactor{secrets: map[string]bool{}}
	r.discover([]byte("--password=" + secret))
	out := r.redact([]byte(`{"` + secret + `":"opaque","other":{"` + secret + `":1}}`))
	if bytes.Contains(out, []byte(secret)) || !json.Valid(out) {
		t.Fatalf("redacted JSON: %s", out)
	}
}

// A credential's JSON structure is not a credential: discovering an
// array-valued credential, by structure or as text, learns its values, not
// the '[' after the key. An unrelated bracket in a log stays, and a repeat
// of the value in free text is masked.
func TestLogCollectStructureIsNotLearnedAsACredential(t *testing.T) {
	const secret = "chap-planted-5d21"
	env := []byte(`{"SW_BLOCK_ISCSI_CHAP_SECRET":["` + secret + `","second-planted-5d21"]}`)
	for name, learn := range map[string]func(*logBundle){
		"structure": func(b *logBundle) { b.discoverValues(env) },
		"text":      func(b *logBundle) { b.discover(env) },
	} {
		b := &logBundle{}
		learn(b)
		out, proven := b.redactor.redactChecked([]byte("[INFO] ready\nlater: chap " + secret + " and second-planted-5d21\n"))
		if !proven || !strings.HasPrefix(string(out), "[INFO] ready\n") ||
			strings.Contains(string(out), secret) || strings.Contains(string(out), "second-planted-5d21") {
			t.Fatalf("%s: proven=%v %q", name, proven, out)
		}
	}
}

// Redaction that learned pure structure as a credential is not proven.
func TestLogCollectLearnedStructureIsNotProven(t *testing.T) {
	r := &bundleRedactor{secrets: map[string]bool{"[": true}}
	if _, proven := r.redactChecked([]byte("[INFO] ready\n")); proven {
		t.Fatal("redaction proven with '[' learned as a credential")
	}
}

// Two JSON keys that collide once sanitized are not told apart by a suffix
// (the suffix could itself be a credential): that artifact is withheld, and
// no byte of the bundle carries any of the known credentials.
func TestLogCollectCollidingJSONKeysAreWithheld(t *testing.T) {
	creds := []string{"alphaAAA", "betaBBBB", "#2"}
	b := logBundle{Version: 1}
	for _, c := range creds {
		b.discover([]byte("--password=" + c))
	}
	b.add("cluster.json", []byte(`{"alphaAAA":1,"betaBBBB":2,"plain":3}`), nil)
	bundle := filepath.Join(t.TempDir(), "bundle")
	if err := b.write(bundle); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(bundle, "cluster.json")); !os.IsNotExist(err) {
		t.Fatal("an artifact whose keys collided once sanitized was written")
	}
	for _, c := range creds {
		if n := bundleOccurrences(t, bundle, c); n != 0 {
			t.Fatalf("%d occurrences of the known credential %q in the bundle", n, c)
		}
	}
}

// Many keys that all sanitize to one (65,536 keys of a and b, both known)
// stop at the first collision: bounded work, and the artifact is withheld.
func TestLogCollectManyCollidingJSONKeysStopAtTheFirst(t *testing.T) {
	b := logBundle{Version: 1}
	b.discover([]byte("--password=a"))
	b.discover([]byte("--password=b"))
	var obj strings.Builder
	obj.WriteByte('{')
	for i := 0; i < 1<<16; i++ {
		if i > 0 {
			obj.WriteByte(',')
		}
		obj.WriteByte('"')
		for bit := 15; bit >= 0; bit-- {
			if i>>bit&1 == 1 {
				obj.WriteByte('b')
			} else {
				obj.WriteByte('a')
			}
		}
		obj.WriteString(`":1`)
	}
	obj.WriteByte('}')
	b.add("cluster.json", []byte(obj.String()), nil)
	bundle := filepath.Join(t.TempDir(), "bundle")
	started := time.Now()
	if err := b.write(bundle); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(started); d > 30*time.Second {
		t.Fatalf("sanitizing colliding keys took %s", d)
	}
	if _, err := os.Stat(filepath.Join(bundle, "cluster.json")); !os.IsNotExist(err) {
		t.Fatal("an artifact whose keys collided once sanitized was written")
	}
}
