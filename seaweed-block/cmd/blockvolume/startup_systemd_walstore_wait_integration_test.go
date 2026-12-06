//go:build linux && subprocess && chunkstore_integration && systemd_integration

package main_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// A plain walstore holder started under the shipped unit's restart policy and
// start limit while blockmaster gives no reply (nothing listens on its
// address) waits inside the process for its store record: through a
// 5-minute outage the unit stays active with no restart, /status says
// waiting_for_master and the journal names the wait; once blockmaster
// starts, the volume serves with no restart. Before, the start exited 75 at
// once, the unit restarted every RestartSec, and after StartLimitBurst
// starts it stayed failed even once the master came back.
//
// A runtime unit file (/run/systemd/system) stands for the installed unit.
func TestWalstoreUnitWaitsForAnUnreachableMasterWithoutBurningItsStartLimit(t *testing.T) {
	if os.Getenv("GAP1_SYSTEMD_AUTHORIZED") != "1" {
		t.Fatal("explicit real-systemd qualification authorization required; no skip counts as proof")
	}
	if os.Geteuid() != 0 {
		t.Fatal("systemd qualification needs root")
	}
	shipped := gap1ShippedPolicy(t)
	interval, burst := shippedStartLimit(t)

	exe := filepath.Join(t.TempDir(), "blockvolume")
	if d := os.Getenv("SWBLOCK_TEST_BINS"); d != "" {
		exe = filepath.Join(d, "blockvolume")
	} else {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		out, err := exec.CommandContext(ctx, "go", "build", "-o", exe, "github.com/seaweedfs/seaweed-block/cmd/blockvolume").CombinedOutput()
		cancel()
		if err != nil {
			t.Fatalf("build blockvolume: %v %s", err, out)
		}
	}
	masterBin := filepath.Join(filepath.Dir(exe), "blockmaster")
	if os.Getenv("SWBLOCK_TEST_BINS") == "" {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		out, err := exec.CommandContext(ctx, "go", "build", "-o", masterBin, "github.com/seaweedfs/seaweed-block/cmd/blockmaster").CombinedOutput()
		cancel()
		if err != nil {
			t.Fatalf("build blockmaster: %v %s", err, out)
		}
	}
	master, data, ctrl, statusAddr, nvme := handoffAddress(t), handoffAddress(t), handoffAddress(t), handoffAddress(t), handoffAddress(t)
	// nothing listens at master until blockmaster starts below

	unit := fmt.Sprintf("swb-c04-walstore-wait-%d.service", os.Getpid())
	writeRuntimeUnit(t, unit, exe, []string{"--master", master, "--server-id", "s1", "--volume-id", "v1", "--replica-id", "r1",
		"--data-addr", data, "--ctrl-addr", ctrl, "--status-addr", statusAddr, "--durable-root", t.TempDir(), "--durable-impl", "walstore",
		"--durable-blocks", "64", "--nvme-listen", nvme, "--nvme-subsysnqn", "nqn.2026-05.io.seaweedfs:v1"}, []string{
		"StartLimitIntervalSec=" + interval,
		"StartLimitBurst=" + burst,
	}, []string{
		"Restart=on-failure",
		"RestartSec=" + shipped["RestartSec"],
		"RestartPreventExitStatus=" + shipped["RestartPreventExitStatus"],
		"TimeoutStopSec=" + shipped["TimeoutStopSec"],
	})
	if out, err := runSystemctl("start", unit); err != nil {
		t.Fatalf("start %s: %v %s", unit, err, out)
	}
	// A 5-minute outage: on the old behaviour the unit has failed after
	// StartLimitBurst starts RestartSec apart, well before this.
	window := 5 * time.Minute
	started := time.Now()
	var state map[string]string
	for time.Since(started) < window {
		time.Sleep(2 * time.Second)
		s, err := gap1ReadUnit(unit)
		if err != nil {
			continue
		}
		state = s
		if s["ActiveState"] == "failed" {
			t.Fatalf("the unit gave up %v into the master outage: NRestarts %s Result %s; journal: %s",
				time.Since(started).Round(time.Second), s["NRestarts"], s["Result"], lastLines(unitJournal(unit), 15))
		}
	}
	journal := unitJournal(unit)
	t.Logf("walstore unit after %v with no master: ActiveState %s NRestarts %s", window, state["ActiveState"], state["NRestarts"])
	if state["ActiveState"] != "active" || state["NRestarts"] != "0" {
		t.Fatalf("after %v: ActiveState %s NRestarts %s; want active with no restart; journal: %s", window, state["ActiveState"], state["NRestarts"], lastLines(journal, 15))
	}
	if !strings.Contains(journal, "waiting for the master at "+master+" to answer this replica's store record: no reply for") {
		t.Fatalf("the journal does not name the wait: %s", lastLines(journal, 15))
	}
	if reason := statusNotReadyReason(statusAddr, "v1"); reason != "waiting_for_master" {
		t.Fatalf("/status NotReadyReason %q during the wait; want waiting_for_master", reason)
	}

	// blockmaster starts: the waiting process goes on and serves, with no restart.
	dir := t.TempDir()
	topo := filepath.Join(dir, "topology.yaml")
	nl := string(rune(10))
	if err := os.WriteFile(topo, []byte("volumes:"+nl+"  - volume_id: v1"+nl+"    slots:"+nl+"      - replica_id: r1"+nl+"        server_id: s1"+nl), 0o644); err != nil {
		t.Fatal(err)
	}
	mlog, err := os.Create(filepath.Join(dir, "blockmaster.log"))
	if err != nil {
		t.Fatal(err)
	}
	mc := exec.Command(masterBin, "--authority-store", filepath.Join(dir, "master"), "--listen", master, "--topology", topo, "--expected-slots-per-volume", "1")
	mc.Stdout, mc.Stderr = mlog, mlog
	if err := mc.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mc.Process.Kill(); _ = mc.Wait(); mlog.Close() })
	back := time.Now()
	for !volumeFrontendReady(statusAddr, "v1") {
		if time.Since(back) > 2*time.Minute {
			b, _ := os.ReadFile(mlog.Name())
			t.Fatalf("v1 never served after blockmaster started; journal: %s; blockmaster: %s", lastLines(unitJournal(unit), 15), lastLines(string(b), 10))
		}
		time.Sleep(time.Second)
	}
	s, _ := gap1ReadUnit(unit)
	t.Logf("walstore unit served %v after blockmaster started: ActiveState %s NRestarts %s", time.Since(back).Round(time.Second), s["ActiveState"], s["NRestarts"])
	if s["ActiveState"] != "active" || s["NRestarts"] != "0" {
		t.Fatalf("after serving: ActiveState %s NRestarts %s; want active with no restart", s["ActiveState"], s["NRestarts"])
	}
}

// statusNotReadyReason is /status's NotReadyReason for vol ("" when unreadable).
func statusNotReadyReason(statusAddr, vol string) string {
	resp, err := http.Get("http://" + statusAddr + "/status?volume=" + vol)
	if err != nil {
		return ""
	}
	defer resp.Body.Close()
	var p struct{ NotReadyReason string }
	if json.NewDecoder(resp.Body).Decode(&p) != nil {
		return ""
	}
	return p.NotReadyReason
}

func lastLines(s string, n int) string {
	lines := strings.Split(strings.TrimSpace(s), string(rune(10)))
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, " | ")
}
