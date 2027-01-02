package master

import (
	"context"
	"errors"
	"log"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/lifecycle"
)

// A volume that no server can take is bound in Kubernetes and its pod waits.
// The product loop says once what every server lacks, again when that
// changes, and nothing any more when the volume has its place.
func TestTheProductLoopSaysWhyAVolumeIsNotPlaced(t *testing.T) {
	h, _ := assignmentProducerMaster(t, true, "", testLayoutCreateVolume)
	buf := &lockedBuffer{}
	h.log = log.New(buf, "", 0)
	lines := func() (out []string) {
		for _, l := range strings.Split(buf.String(), "\n") {
			if strings.Contains(l, " is not placed: ") {
				out = append(out, l)
			}
		}
		return out
	}
	node := func(server string, free ...uint64) {
		t.Helper()
		n := lifecycle.NodeRegistration{ServerID: server, DataAddr: "127.0.0.1:9200", CtrlAddr: "127.0.0.1:9100"}
		for i, f := range free {
			n.Pools = append(n.Pools, lifecycle.StoragePool{PoolID: string(rune('a' + i)), TotalBytes: 8 << 20, FreeBytes: f, BlockSize: 4096})
		}
		if _, err := h.Lifecycle().Nodes.RegisterNode(n); err != nil {
			t.Fatal(err)
		}
	}
	tick := func() {
		t.Helper()
		if _, err := h.RunLifecycleProductTick(); err != nil {
			t.Fatal(err)
		}
	}
	h.workspaceMu.Lock()
	_, err := h.createLifecycleVolume(context.Background(), lifecycle.VolumeSpec{VolumeID: "v1", SizeBytes: 4 << 20, ReplicationFactor: 2})
	h.workspaceMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	node("node-a", 2<<20, 1<<20)
	node("node-b", 8<<20)
	const first = "blockmaster: volume v1 is not placed: 1 of the 2 servers that it needs can take it; node-a: no pool with 4194304 bytes free (the largest has 2097152) (logged once until it changes)"
	tick()
	tick()
	node("node-b", 8<<20) // a report that changes nothing
	tick()
	if got := lines(); len(got) != 1 || got[0] != first {
		t.Fatalf("log:\n%s\nwant once:\n%s", strings.Join(got, "\n"), first)
	}
	node("node-a", 3<<20)
	tick()
	if got := lines(); len(got) != 2 || !strings.Contains(got[1], "the largest has 3145728") {
		t.Fatalf("log after the pool grew:\n%s", strings.Join(got, "\n"))
	}
	node("node-a", 8<<20)
	tick()
	if _, ok := h.Lifecycle().Placements.GetPlacement("v1"); !ok || len(lines()) != 2 {
		t.Fatalf("placed %t, log:\n%s", ok, strings.Join(lines(), "\n"))
	}
}

// Any other reason is logged as well, and a reason that went away and came
// back is logged again.
func TestAPlacementThatCannotBeWrittenIsLogged(t *testing.T) {
	h, buf := gateLogMaster(t)
	failed := func(file string) []lifecycle.ReconcileResult {
		return []lifecycle.ReconcileResult{{VolumeID: "v1", Err: errors.New("disk full: " + file)}}
	}
	for _, r := range [][]lifecycle.ReconcileResult{failed("1.tmp"), failed("2.tmp"), {{VolumeID: "v1", Applied: true}}, failed("3.tmp")} {
		h.noteUnplaced(r)
	}
	if got := strings.Count(buf.String(), "volume v1 is not placed: disk full"); got != 2 {
		t.Fatalf("logged %d times, want 2:\n%s", got, buf.String())
	}
}
