//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// This opt-in procedure uses the kernel's block I/O retry path, not passthrough
// commands or the userspace test initiator. The lab's retained build overlay
// holds the holder's first write Busy for 2 s before any storage I/O.
func TestProcedureKernelReadinessRetryDelay(t *testing.T) {
	if os.Getenv("SWBLOCK_NVME_RETRY_KERNEL") != "1" {
		t.Skip("requires a disposable root Linux host and the retained 2s Busy overlay")
	}
	budget, err := os.ReadFile("/sys/module/nvme_core/parameters/max_retries")
	if err != nil || strings.TrimSpace(string(budget)) != "5" {
		t.Fatalf("kernel max_retries=%q err=%v; require default5", budget, err)
	}
	uuid, err := os.ReadFile("/proc/sys/kernel/random/uuid")
	if err != nil {
		t.Fatal(err)
	}
	token := strings.TrimSpace(string(uuid))
	nqn := "nqn.2026-12.io.seaweedfs:retry-" + strings.ReplaceAll(token, "-", "")
	root := t.TempDir()
	receipt := filepath.Join(root, "busy-started")
	t.Setenv("SWBLOCK_TEST_BUSY_RECEIPT", receipt)
	env := startHandoffEnvWith(t, 1, nil)
	env.volExtra = []string{"--nvme-subsysnqn", nqn, "--chunk-capture-interval", "0", "--chunk-snapshot-schedule", "off"}
	holder := env.start(t, "kernel-retry-holder", "s1")
	env.adopt(t, holder, "s1")
	host, port, err := net.SplitHostPort(env.hosts["s1"].nvme)
	if err != nil {
		t.Fatal(err)
	}
	fabric, err := os.OpenFile("/dev/nvme-fabrics", os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	var controller string
	connected := false
	// Keep the fabrics fd (and its kernel controller reference) until teardown.
	t.Cleanup(func() {
		defer func() {
			if err := fabric.Close(); err != nil {
				t.Errorf("close fabrics handle: %v", err)
			}
		}()
		if controller == "" {
			if connected {
				t.Error("connected controller identity unresolved; cleanup not proven")
			}
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := disconnectRetryController(ctx, controller, nqn); err != nil {
			t.Errorf("owned controller teardown unresolved: %v", err)
		}
	})
	_, err = fabric.WriteString(fmt.Sprintf("transport=tcp,traddr=%s,trsvcid=%s,nqn=%s,hostnqn=nqn.2026-12.io.seaweedfs:host-%s,hostid=%s,nr_io_queues=1", host, port, nqn, token, token))
	if err != nil {
		t.Fatalf("kernel connect: %v", err)
	}
	connected = true
	answer, err := io.ReadAll(io.LimitReader(fabric, 4096))
	if err != nil {
		t.Fatalf("read acquired controller identity: %v", err)
	}
	instance, err := retryControllerInstance(string(answer))
	if err != nil {
		t.Fatal(err)
	}
	controller = filepath.Join("/sys/class/nvme", fmt.Sprintf("nvme%d", instance))
	t.Logf("acquired own controller %s answer=%q", controller, answer)
	var device string
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		blocks, _ := filepath.Glob("/sys/block/nvme*n*")
		for _, block := range blocks {
			got, _ := os.ReadFile(filepath.Join(block, "device", "subsysnqn"))
			if strings.TrimSpace(string(got)) == nqn {
				candidate := "/dev/" + filepath.Base(block)
				info, statErr := os.Stat(candidate)
				if os.IsNotExist(statErr) {
					continue
				} // hidden multipath component
				if statErr != nil {
					t.Fatalf("stat own namespace %s: %v", candidate, statErr)
				}
				if info.Mode()&os.ModeDevice == 0 || info.Mode()&os.ModeCharDevice != 0 {
					t.Fatalf("own namespace %s is not a block device: %s", candidate, info.Mode())
				}
				device = candidate
				break
			}
		}
		if device != "" {
			break
		}
	}
	if device == "" {
		t.Fatalf("no own namespace for %s", nqn)
	}
	payload := bytes.Repeat([]byte{0x6d}, 4096)
	source := filepath.Join(root, "payload")
	if err := os.WriteFile(source, payload, 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	started := time.Now()
	out, err := exec.CommandContext(ctx, "dd", "if="+source, "of="+device, "bs=4096", "count=1", "oflag=direct", "conv=nocreat,fdatasync", "status=none").CombinedOutput()
	elapsed := time.Since(started)
	t.Logf("kernel default retries=5 device=%s write_elapsed=%s err=%v output=%s", device, elapsed, err, out)
	if err != nil {
		t.Fatalf("kernel write failed inside 2s Busy window: %v %s", err, out)
	}
	if elapsed < 1900*time.Millisecond {
		t.Fatalf("2s hold was not exercised: elapsed=%s", elapsed)
	}
	if _, err := os.Stat(receipt); err != nil {
		t.Fatalf("missing controlled Busy witness: %v", err)
	}
	got, err := exec.CommandContext(ctx, "dd", "if="+device, "bs=4096", "count=1", "iflag=direct", "status=none").Output()
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("kernel readback err=%v bytes=%d equal=%t", err, len(got), bytes.Equal(got, payload))
	}
}
