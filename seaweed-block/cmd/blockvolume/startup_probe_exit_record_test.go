package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/masterpb"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type startupDeadlineFiler struct {
	groupFiler
	probes atomic.Int32
}

func (f *startupDeadlineFiler) CreateEntry(ctx context.Context, r *filerpb.CreateEntryRequest) (*filerpb.CreateEntryResponse, error) {
	if r.Entry.GetName() == "HEAD" && strings.Contains(r.Directory, "/.startup-head-probe-") {
		f.probes.Add(1)
		return nil, status.Error(codes.DeadlineExceeded, "startup metadata waited behind assign retries")
	}
	return f.groupFiler.CreateEntry(ctx, r)
}

func serveStartupExitFixture(t *testing.T, lis net.Listener, server *grpc.Server) {
	t.Helper()
	joined := make(chan struct{})
	go func() { defer close(joined); _ = server.Serve(lis) }()
	t.Cleanup(func() {
		server.Stop()
		select {
		case <-joined:
		case <-time.After(time.Second):
			t.Error("startup fixture server did not join")
		}
	})
}

func TestStartupProbeExitRecordChild(t *testing.T) {
	if os.Getenv("STARTUP_PROBE_RECORD_CHILD") == "" {
		return
	}
	f, err := parseFlags([]string{
		"--master", os.Getenv("STARTUP_PROBE_MASTER"), "--server-id", "server-a",
		"--volume-id", "volume-a", "--replica-id", "replica-a",
		"--data-addr", "127.0.0.1:0", "--ctrl-addr", "127.0.0.1:0",
		"--durable-root", os.Getenv("STARTUP_PROBE_ROOT"), "--fault-marker-dir", os.Getenv("STARTUP_PROBE_ROOT") + "-faults", "--durable-impl", "walstore-chunk",
		"--workspace-lease", "--chunk-filer", os.Getenv("STARTUP_PROBE_FILER"),
		"--chunk-snapshot-schedule", "off",
	})
	if err != nil {
		t.Fatal(err)
	}
	os.Exit(run(f))
}

// This crosses the holder process, the real catalog RPC adapter, the startup
// error branch and the diagnostic file. A direct call to the classifier or a
// synthetic exit decision cannot establish this composition.
func TestStartupProbeTimeoutLastExitRecord(t *testing.T) {
	masterLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	master := grpc.NewServer()
	// Close the listener even if acquiring the next fixture fails.
	t.Cleanup(func() { _ = masterLis.Close() })
	filerLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	filer := grpc.NewServer()
	_, masterPort, _ := net.SplitHostPort(masterLis.Addr().String())
	_, filerPort, _ := net.SplitHostPort(filerLis.Addr().String())
	masterAddress := "127.0.0.1:9333." + masterPort
	masterpb.RegisterSeaweedServer(master, &groupMaster{leader: masterAddress, filers: []string{"127.0.0.1:8888." + filerPort}})
	control.RegisterLifecycleServiceServer(master, &storeRecordMaster{mode: "creating"})
	serveStartupExitFixture(t, masterLis, master)
	fixture := &startupDeadlineFiler{groupFiler: groupFiler{master: masterAddress, store: chunkstore.NewMemFiler()}}
	filerpb.RegisterSeaweedFilerServer(filer, fixture)
	serveStartupExitFixture(t, filerLis, filer)

	root := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestStartupProbeExitRecordChild$")
	cmd.WaitDelay = time.Second
	cmd.Env = append(os.Environ(), "STARTUP_PROBE_RECORD_CHILD=1", "STARTUP_PROBE_ROOT="+root,
		"STARTUP_PROBE_MASTER="+masterLis.Addr().String(), "STARTUP_PROBE_FILER="+filerLis.Addr().String())
	var output bytes.Buffer
	cmd.Stdout, cmd.Stderr = &output, &output
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	joined := make(chan error, 1)
	go func() { joined <- cmd.Wait() }()
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			select {
			case <-joined:
			case <-time.After(5 * time.Second):
				t.Error("holder child did not join")
			}
		}
	})
	err = <-joined
	var exit *exec.ExitError
	if ctx.Err() != nil || !errors.As(err, &exit) || exit.ExitCode() != 75 {
		t.Fatalf("holder did not select retry class: err=%v parent=%v output=%s", err, ctx.Err(), output.Bytes())
	}
	if fixture.probes.Load() != 1 {
		t.Fatalf("startup HEAD RPC count=%d; test did not reach its intended boundary", fixture.probes.Load())
	}
	raw, err := os.ReadFile(filepath.Join(root, ".last-exit-7fcee37a07499603ba45ee100d8e667e.json"))
	if err != nil {
		t.Fatalf("probe timeout did not retain a last-exit record: %v; output=%s", err, output.Bytes())
	}
	var record struct {
		Code   int    `json:"code"`
		Reason string `json:"reason"`
	}
	if err := json.Unmarshal(raw, &record); err != nil {
		t.Fatal(err)
	}
	if record.Code != 75 || record.Reason != "startup_probe_timeout" {
		t.Fatalf("probe timeout was replaced in the record: %s; output=%s", raw, output.Bytes())
	}
}
