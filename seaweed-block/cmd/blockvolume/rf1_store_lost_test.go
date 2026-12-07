//go:build subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// TestRF1HolderOnAWipedStateDirectoryRefusesStoreLost: the real RF1 path,
// composed on the production binaries with no state seeded.
//
//  1. blockmaster binds v1 to its one replica; the holder creates its store,
//     the master records it, and the holder serves.
//  2. Block A is written and flushed (acknowledged) and reads back.
//  3. The holder is killed, its state directory wiped, and it is restarted.
//  4. It exits 78 store_lost and writes only its exit diagnostic: it never
//     comes up on a fresh empty store, which would read A as zeros.
//
// The binaries are built with a bound (an overrun stops the test binary),
// and every child is killed and joined on every exit path: a child whose
// join does not finish stops the test binary before the fixtures are
// removed.
func TestRF1HolderOnAWipedStateDirectoryRefusesStoreLost(t *testing.T) {
	bins := buildRF1Binaries(t)
	h := &plannedHandoffHarness{dir: t.TempDir(), t: t}
	var children []*daemon
	// Registered after the fixture directory and before any child, so it runs
	// after every child's own cleanup and before the fixtures are removed. A
	// child whose join did not finish (the harness's reap ceiling only skips)
	// stops the test binary here.
	t.Cleanup(func() {
		for _, d := range children {
			select {
			case <-d.done:
			default:
				fmt.Fprintln(os.Stderr, "FAIL:", d.name, "was not joined; stopping the test binary before its fixtures are removed")
				os.Exit(1)
			}
		}
	})
	h.masterAddr = handoffAddress(t)
	data, ctrl, status, nvme := handoffAddress(t), handoffAddress(t), handoffAddress(t), handoffAddress(t)
	root := filepath.Join(h.dir, "vol-s1")
	spec := filepath.Join(h.dir, "cluster-spec.yaml")
	if err := os.WriteFile(spec, []byte("nodes:\n  - server_id: s1\n    data_addr: "+data+"\n    ctrl_addr: "+ctrl+
		"\nvolumes:\n  - id: v1\n    size_bytes: 268435456\n    replication_factor: 1\n    placements:\n      - server_id: s1\n        replica_id: r1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	master := h.start(t, "blockmaster", bins.master,
		"--authority-store", filepath.Join(h.dir, "master", "authority"), "--lifecycle-store", filepath.Join(h.dir, "master", "lifecycle"),
		"--cluster-spec", spec, "--expected-slots-per-volume", "1", "--lifecycle-product-loop-interval", "200ms", "--listen", h.masterAddr)
	children = append(children, master)
	master.waitLog(t, 30*time.Second, "blockmaster: lock acquired")
	lockDir := root + ".locks"
	if err := os.MkdirAll(lockDir, 0o700); err != nil {
		t.Fatal(err)
	}
	args := []string{"--volume-lock-dir-test-only", lockDir, "--master", h.masterAddr, "--server-id", "s1", "--volume-id", "v1",
		"--replica-id", "r1", "--data-addr", data, "--ctrl-addr", ctrl, "--status-addr", status,
		"--durable-root", root, "--durable-impl", "walstore", "--durable-blocks", "65536", "--durable-blocksize", "4096",
		"--heartbeat-interval", "200ms", "--t1-readiness", "--nvme-listen", nvme, "--nvme-subsysnqn", plannedHandoffNQN}
	first := h.start(t, "blockvolume-s1", bins.volume, args...)
	children = append(children, first)

	// 1-2. It serves (only once the master recorded its store) and A is
	// acknowledged.
	h.waitPrimaryAt(t, status, 1)
	acked := bytes.Repeat([]byte{0xa1}, 4096)
	c := dialNVMe(t, nvme, plannedHandoffNQN)
	c.write(t, 0, acked)
	c.flush(t) // the acknowledgement
	if got := c.read(t, 0, len(acked)); !bytes.Equal(got, acked) {
		t.Fatal("block A did not read back before the wipe")
	}
	c.close()

	// 3. Killed, wiped, restarted.
	first.kill(t)
	if err := os.RemoveAll(root); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	wiped := h.start(t, "blockvolume-s1-wiped", bins.volume, args...)
	children = append(children, wiped)

	// 4. It refuses without creating store or recovery metadata.
	err := wiped.wait(60 * time.Second)
	var ee *exec.ExitError
	if !errors.As(err, &ee) || ee.ExitCode() != 78 || !wiped.has("store_lost") {
		t.Fatalf("the restart on a wiped state directory: %v, want exit 78 store_lost\n%s", err, wiped.tail(40))
	}
	assertStoreLostRootContainsOnlyDiagnostic(t, root)
}

// buildRF1Binaries builds blockmaster and blockvolume like buildG54Binaries,
// bounded: each build writes to a file (its exit is its whole join), and one
// that does not finish in 5 minutes stops the test binary before the output
// directory is removed (go build's own children may still write there).
func buildRF1Binaries(t *testing.T) l2bins {
	t.Helper()
	dir := t.TempDir()
	suf := ""
	if isWindows() {
		suf = ".exe"
	}
	bins := l2bins{master: filepath.Join(dir, "blockmaster"+suf), volume: filepath.Join(dir, "blockvolume"+suf)}
	for _, b := range []struct{ pkg, out string }{
		{"github.com/seaweedfs/seaweed-block/cmd/blockmaster", bins.master},
		{"github.com/seaweedfs/seaweed-block/cmd/blockvolume", bins.volume},
	} {
		log, err := os.Create(b.out + ".build.log")
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command("go", "build", "-o", b.out, b.pkg)
		cmd.Stdout, cmd.Stderr = log, log
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		built := make(chan error, 1)
		go func() { built <- cmd.Wait() }()
		select {
		case err := <-built:
			_ = log.Close()
			if err != nil {
				out, _ := os.ReadFile(log.Name())
				t.Fatalf("build %s: %v: %s", b.pkg, err, out)
			}
		case <-time.After(5 * time.Minute):
			_ = cmd.Process.Kill()
			fmt.Fprintln(os.Stderr, "FAIL: go build", b.pkg, "did not finish within 5 min; stopping the test binary before its output is removed")
			os.Exit(1)
		}
	}
	return bins
}

// A refusal may write its derived diagnostic, but no store or recovery metadata.
func assertStoreLostRootContainsOnlyDiagnostic(t *testing.T, root string) {
	t.Helper()
	entries, err := os.ReadDir(root)
	if err != nil || len(entries) != 1 || entries[0].Name() != ".last-exit-3bfc269594ef649228e9a74bab00f042.json" || !entries[0].Type().IsRegular() {
		t.Fatalf("unexpected state after store-lost refusal: %v %v", entries, err)
	}
	data, err := os.ReadFile(filepath.Join(root, entries[0].Name()))
	if err != nil {
		t.Fatal(err)
	}
	var record struct {
		Version int    `json:"version"`
		Code    int    `json:"code"`
		Reason  string `json:"reason"`
		Facts   struct {
			VolumeID string `json:"volume_id"`
		} `json:"facts"`
	}
	if err := json.Unmarshal(data, &record); err != nil {
		t.Fatal(err)
	}
	if record.Version != 1 || record.Code != 78 || record.Reason != "store_lost" || record.Facts.VolumeID != "v1" {
		t.Fatalf("invalid store-lost diagnostic: %+v", record)
	}
}
