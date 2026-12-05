//go:build linux && subprocess && chunkstore_integration && systemd_integration

package main_test

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// A plain walstore holder started under the shipped unit's restart policy and
// start limit while blockmaster gives no reply (nothing listens on its
// address) waits inside the process for its store record: for longer than
// the start limit's burst at the restart delay would take, the unit stays
// active with no restart, and the journal names the wait. Before, the start
// exited 75 at once, the unit restarted every RestartSec, and after
// StartLimitBurst starts it stayed failed even once the master came back.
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
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	master := ln.Addr().String()
	ln.Close() // nothing listens: every call gets no reply

	unit := fmt.Sprintf("swb-c04-walstore-wait-%d.service", os.Getpid())
	writeRuntimeUnit(t, unit, exe, []string{"--master", master, "--server-id", "s1", "--volume-id", "v1", "--replica-id", "r1",
		"--data-addr", "127.0.0.1:0", "--ctrl-addr", "127.0.0.1:0", "--durable-root", t.TempDir(), "--durable-impl", "walstore",
		"--durable-blocks", "64"}, []string{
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
	// Burst starts at RestartSec apart, plus margin: on the old behaviour the
	// unit has failed well before this.
	window := 150 * time.Second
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
	if !strings.Contains(journal, "waiting for the master to answer this replica's store record") {
		t.Fatalf("the journal does not name the wait: %s", lastLines(journal, 15))
	}
}

func lastLines(s string, n int) string {
	lines := strings.Split(strings.TrimSpace(s), string(rune(10)))
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, " | ")
}
