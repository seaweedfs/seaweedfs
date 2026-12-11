//go:build linux

package master

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
)

func TestLifecyclePersistenceFailureStopsTheProcess(t *testing.T) {
	for _, kind := range []string{"nodes", "placements", "volumes", "concurrent"} {
		t.Run(kind, func(t *testing.T) {
			root := t.TempDir()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestLifecyclePersistenceExitChild$", "-test.timeout=8s")
			cmd.Env = append(os.Environ(), "LIFECYCLE_EXIT_ROOT="+root, "LIFECYCLE_EXIT_KIND="+kind)
			out, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if ctx.Err() != nil || !errors.As(err, &exit) || exit.ExitCode() != authority.ExitDurabilityUnknown {
				t.Fatalf("master failed to exit74: %v context=%v\n%s", err, ctx.Err(), out)
			}
			text := string(out)
			record := "new.json"
			if kind == "volumes" {
				record = "kept.json"
			}
			if strings.Count(text, "exiting so the supervisor restarts from durable state") != 1 || !strings.Contains(text, "ERROR") || !strings.Contains(text, "reason=lifecycle_persist_failed") || !strings.Contains(text, record) || !strings.Contains(text, filepath.Join(root, "lifecycle")) {
				t.Fatalf("missing single record/store/error line: %s", text)
			}
			recovery := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestLifecyclePersistenceRecoveryChild$", "-test.timeout=8s")
			recovery.Env = append(os.Environ(), "LIFECYCLE_RECOVERY_ROOT="+root, "LIFECYCLE_EXIT_KIND="+kind)
			if out, err := recovery.CombinedOutput(); err != nil {
				t.Fatalf("bounded recovery: %v context=%v\n%s", err, ctx.Err(), out)
			}
		})
	}
}

func TestLifecyclePersistenceRecoveryChild(t *testing.T) {
	root := os.Getenv("LIFECYCLE_RECOVERY_ROOT")
	if root == "" {
		t.Skip("bounded recovery subprocess")
	}
	kind := os.Getenv("LIFECYCLE_EXIT_KIND")
	h, err := New(Config{Listen: "127.0.0.1:0", AuthorityStoreDir: filepath.Join(root, "authority"), LifecycleStoreDir: filepath.Join(root, "lifecycle"), FailStopLifecycleWrites: true})
	if err != nil {
		t.Fatal("restart", err)
	}
	h.Start()
	t.Cleanup(func() {
		c, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if err := h.Close(c); err != nil {
			t.Error(err)
		}
	})
	kinds := []string{kind}
	if kind == "concurrent" {
		kinds = []string{"nodes", "placements"}
	}
	for _, part := range kinds {
		raw, err := os.ReadFile(filepath.Join(root, "lifecycle", part, "kept.json"))
		if err != nil {
			t.Fatal(err)
		}
		want, err := os.ReadFile(filepath.Join(root, part+"-sha256"))
		if err != nil || fmt.Sprintf("%x", sha256.Sum256(raw)) != string(want) {
			t.Fatalf("restart changed committed %s: %v", part, err)
		}
		var kept, failed bool
		switch part {
		case "nodes":
			_, kept = h.Lifecycle().Nodes.GetNodeSnapshot("kept")
			_, failed = h.Lifecycle().Nodes.GetNodeSnapshot("new")
		case "placements":
			_, kept = h.Lifecycle().Placements.GetPlacementSnapshot("kept")
			_, failed = h.Lifecycle().Placements.GetPlacementSnapshot("new")
		case "volumes":
			_, kept = h.Lifecycle().Volumes.GetVolumeSnapshot("kept")
			_, failed = h.Lifecycle().Volumes.GetVolumeSnapshot("new")
		}
		if !kept || failed {
			t.Fatalf("restart published wrong %s records", part)
		}
		entries, err := os.ReadDir(filepath.Join(root, "lifecycle", part))
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".json") {
				raw, err := os.ReadFile(filepath.Join(root, "lifecycle", part, entry.Name()))
				if err != nil || !json.Valid(raw) {
					t.Fatalf("partial record %s: %v", entry.Name(), err)
				}
			}
		}
	}
}

type blockedLifecycleLog struct {
	entered chan struct{}
	once    sync.Once
}

func (w *blockedLifecycleLog) Write(p []byte) (int, error) {
	w.once.Do(func() { close(w.entered) })
	select {}
}

func TestLifecycleFailStopExitsWithBlockedLogger(t *testing.T) {
	for _, mode := range []string{"writer", "held-lock"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestLifecycleBlockedLoggerChild$", "-test.timeout=4s")
			cmd.Env = append(os.Environ(), "LIFECYCLE_BLOCKED_LOG="+mode)
			out, err := cmd.CombinedOutput()
			exited := time.Now()
			var exit *exec.ExitError
			if ctx.Err() != nil || !errors.As(err, &exit) || exit.ExitCode() != authority.ExitDurabilityUnknown {
				t.Fatalf("blocked logger prevented own exit74: %v context=%v\n%s", err, ctx.Err(), out)
			}
			var triggered int64
			for _, line := range strings.Split(string(out), "\n") {
				if v, ok := strings.CutPrefix(line, "lifecycle-failure-triggered="); ok {
					triggered, _ = strconv.ParseInt(v, 10, 64)
				}
			}
			if triggered == 0 {
				t.Fatalf("child did not report its failure trigger:\n%s", out)
			}
			// One-second deadline plus one second of scheduler tolerance; the
			// subprocess watchdog above is separate and longer.
			if elapsed := exited.Sub(time.Unix(0, triggered)); elapsed > 2*time.Second {
				t.Fatalf("exit took %s after the failure, want within the one-second deadline", elapsed)
			}
		})
	}
}

func TestLifecycleBlockedLoggerChild(t *testing.T) {
	mode := os.Getenv("LIFECYCLE_BLOCKED_LOG")
	if mode == "" {
		t.Skip("bounded blocked-sink child")
	}
	w := &blockedLifecycleLog{entered: make(chan struct{})}
	logger := log.New(w, "", 0)
	if mode == "held-lock" {
		go logger.Print("earlier message")
		<-w.entered
	}
	fail := lifecycleFailStop(logger)
	fmt.Printf("lifecycle-failure-triggered=%d\n", time.Now().UnixNano())
	go fail(&lifecycle.RecordPersistenceError{Store: "nodes", Record: "v.json", Err: errors.New("fixture")})
	fail(&lifecycle.RecordPersistenceError{Store: "placements", Record: "v.json", Err: errors.New("fixture")})
	os.Exit(91)
}

func TestLifecyclePersistenceExitChild(t *testing.T) {
	root := os.Getenv("LIFECYCLE_EXIT_ROOT")
	if root == "" {
		t.Skip("bounded fail-stop subprocess")
	}
	h, err := New(Config{Listen: "127.0.0.1:0", AuthorityStoreDir: filepath.Join(root, "authority"), LifecycleStoreDir: filepath.Join(root, "lifecycle"), FailStopLifecycleWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	h.Start()
	put := func(kind, id string) error {
		switch kind {
		case "nodes":
			_, err := h.Lifecycle().Nodes.RegisterNode(lifecycle.NodeRegistration{ServerID: id, Addr: "127.0.0.1:19001"})
			return err
		case "placements":
			_, err := h.Lifecycle().Placements.ApplyPlan(lifecycle.PlacementPlan{VolumeID: id, DesiredRF: 1, Candidates: []lifecycle.PlacementCandidate{{ServerID: "node", ReplicaID: "r1", Source: lifecycle.PlacementSourceExistingReplica}}})
			return err
		default:
			_, err := h.Lifecycle().Volumes.CreateVolume(lifecycle.VolumeSpec{VolumeID: id, SizeBytes: 1 << 20, ReplicationFactor: 1})
			return err
		}
	}
	kinds := []string{os.Getenv("LIFECYCLE_EXIT_KIND")}
	if kinds[0] == "concurrent" {
		kinds = []string{"nodes", "placements"}
	}
	for _, kind := range kinds {
		if err := put(kind, "kept"); err != nil {
			t.Fatal(err)
		}
		raw, err := os.ReadFile(filepath.Join(root, "lifecycle", kind, "kept.json"))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, kind+"-sha256"), []byte(fmt.Sprintf("%x", sha256.Sum256(raw))), 0600); err != nil {
			t.Fatal(err)
		}
		if kind == "volumes" {
			continue
		}
		block := filepath.Join(root, "lifecycle", kind, "new.json")
		if err := os.Mkdir(block, 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(block, "blocker"), []byte("fixture"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	var descriptors []*os.File
	if kinds[0] == "volumes" {
		// Attach has no pre-write record lookup on disk. Exhaust only this child's
		// descriptor budget so CreateTemp fails while its committed file stays intact.
		var limit syscall.Rlimit
		if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &limit); err != nil {
			t.Fatal(err)
		}
		if limit.Cur > 128 {
			limit.Cur = 128
		}
		if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &limit); err != nil {
			t.Fatal(err)
		}
		for {
			file, err := os.Open(os.DevNull)
			if errors.Is(err, syscall.EMFILE) {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			descriptors = append(descriptors, file)
		}
	}
	start := make(chan struct{})
	done := make(chan error, len(kinds))
	for _, kind := range kinds {
		go func(kind string) {
			<-start
			if kind == "volumes" {
				_, err := h.Lifecycle().Volumes.AttachVolume("kept", "node")
				done <- err
				return
			}
			done <- put(kind, "new")
		}(kind)
	}
	close(start)
	for range kinds {
		if err := <-done; err != nil {
			fmt.Fprintln(os.Stderr, "persistence error returned instead of exiting:", err)
			os.Exit(91)
		}
	}
	runtime.KeepAlive(descriptors)
	fmt.Fprintln(os.Stderr, "failed persistence did not stop master")
	os.Exit(92)
}
