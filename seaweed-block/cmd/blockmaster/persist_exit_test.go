//go:build linux

package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/host/master"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
)

func TestMasterImportPersistenceFailureExitsAndRecovers(t *testing.T) {
	root := t.TempDir()
	nodeDir := filepath.Join(root, "lifecycle", "nodes")
	store, err := lifecycle.OpenNodeInventoryStore(nodeDir)
	if err != nil {
		t.Fatal(err)
	}
	old := lifecycle.NodeRegistration{ServerID: "kept", Addr: "127.0.0.1:19001"}
	old, err = store.RegisterNode(old)
	if err != nil {
		t.Fatal(err)
	}
	// A real rename failure, even as root; the preceding committed record
	// stays untouched. Directories are not parsed as JSON records on reload.
	block := filepath.Join(nodeDir, "new.json")
	if err := os.Mkdir(block, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(block, "blocker"), []byte("fixture"), 0600); err != nil {
		t.Fatal(err)
	}
	spec := filepath.Join(root, "spec.yaml")
	if err := os.WriteFile(spec, []byte("nodes:\n  - server_id: new\n    addr: 127.0.0.1:19002\n"), 0600); err != nil {
		t.Fatal(err)
	}
	args := []string{"--listen", "127.0.0.1:0", "--authority-store", filepath.Join(root, "authority"), "--lifecycle-store", filepath.Join(root, "lifecycle"), "--cluster-spec", spec}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestGuardHelperProcess$", "-test.timeout=8s")
	cmd.Env = append(os.Environ(), guardHelperEnv+"="+strings.Join(args, guardHelperSep))
	out, runErr := cmd.CombinedOutput()
	var exit *exec.ExitError
	if ctx.Err() != nil || !errors.As(runErr, &exit) || exit.ExitCode() != authority.ExitDurabilityUnknown {
		t.Fatalf("master did not fail-stop with exit74: %v context=%v\n%s", runErr, ctx.Err(), out)
	}
	text := string(out)
	if strings.Count(text, "exiting so the supervisor restarts from durable state") != 1 || !strings.Contains(text, "ERROR") || !strings.Contains(text, "reason=lifecycle_persist_failed") || !strings.Contains(text, "new.json") || !strings.Contains(text, nodeDir) {
		t.Fatalf("missing single persistence ERROR: %s", text)
	}
	oldRaw, err := json.Marshal(old)
	if err != nil {
		t.Fatal(err)
	}
	recovery := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMasterImportPersistenceRecoveryChild$", "-test.timeout=8s")
	recovery.Env = append(os.Environ(), "MASTER_RECOVERY_ROOT="+root, "MASTER_RECOVERY_OLD="+string(oldRaw))
	if out, err := recovery.CombinedOutput(); err != nil {
		t.Fatalf("bounded recovery: %v context=%v\n%s", err, ctx.Err(), out)
	}
}

func TestMasterImportPersistenceRecoveryChild(t *testing.T) {
	root := os.Getenv("MASTER_RECOVERY_ROOT")
	if root == "" {
		t.Skip("bounded recovery subprocess")
	}
	nodeDir := filepath.Join(root, "lifecycle", "nodes")
	var old lifecycle.NodeRegistration
	if err := json.Unmarshal([]byte(os.Getenv("MASTER_RECOVERY_OLD")), &old); err != nil {
		t.Fatal(err)
	}
	// A new master must load the complete committed record, not a speculative
	// new registration or partial JSON from the failed write.
	h, err := master.New(master.Config{Listen: "127.0.0.1:0", AuthorityStoreDir: filepath.Join(root, "authority"), LifecycleStoreDir: filepath.Join(root, "lifecycle")})
	if err != nil {
		t.Fatal(err)
	}
	h.Start()
	t.Cleanup(func() {
		closeCtx, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if err := h.Close(closeCtx); err != nil {
			t.Error(err)
		}
	})
	if got, ok := h.Lifecycle().Nodes.GetNodeSnapshot("kept"); !ok || got.ServerID != old.ServerID || got.Addr != old.Addr || !got.SeenAt.Equal(old.SeenAt) {
		t.Fatalf("committed record lost on restart: %+v %v", got, ok)
	}
	if _, ok := h.Lifecycle().Nodes.GetNodeSnapshot("new"); ok {
		t.Fatal("failed record appeared on restart")
	}
	entries, err := os.ReadDir(nodeDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".json") {
			raw, err := os.ReadFile(filepath.Join(nodeDir, entry.Name()))
			if err != nil || !json.Valid(raw) {
				t.Fatalf("partial record %s: %v", entry.Name(), err)
			}
		}
	}
}
