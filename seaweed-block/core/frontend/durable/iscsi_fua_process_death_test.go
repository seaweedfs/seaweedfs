package durable_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/iscsi"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

const fuaDeathLBA = 3

// fuaDeathPayload is a distinct nonzero block.
func fuaDeathPayload() []byte {
	p := make([]byte, 4096)
	for i := range p {
		p[i] = byte(0xA5 ^ i*7)
	}
	return p
}

// A WRITE(10) with FUA that got GOOD on a real WAL store survives the
// process's abrupt death (SIGKILL; no Flush, no SYNCHRONIZE CACHE, no
// Close): the store reopens, recovers and reads the same block.
//
// This is process-death recovery only, NOT a power-loss proof: the killed
// process's page cache survives it, so an omitted Sync would pass here
// too. The call-order red (TestISCSIWriteWithFUASyncsBeforeGood) is what
// shows the Sync precedes GOOD.
func TestISCSIFUAWriteSurvivesProcessDeath(t *testing.T) {
	if os.Getenv("FUA_DEATH_STORE") != "" {
		t.Skip("child")
	}
	path := filepath.Join(t.TempDir(), "v1.bin")
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestISCSIFUAWriteSurvivesProcessDeathChild$", "-test.v")
	cmd.Env = append(os.Environ(), "FUA_DEATH_STORE="+path)
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	got := ""
	sc := bufio.NewScanner(out)
	for sc.Scan() {
		if line := sc.Text(); strings.HasPrefix(line, "FUA-") {
			got = line
			break
		}
	}
	// The child holds the store open; it dies now, with no Close.
	killErr := cmd.Process.Kill()
	_ = cmd.Wait() // always reaped, even when the kill failed
	if killErr != nil {
		t.Fatalf("kill the child: %v (it must still be running, holding the store)", killErr)
	}
	// A forced death, not a normal exit (on Linux: ended by SIGKILL).
	if err := forcedDeath(cmd.ProcessState); err != nil {
		t.Fatal(err)
	}
	if got != "FUA-GOOD" {
		t.Fatalf("child reported %q; want FUA-GOOD", got)
	}
	s, err := storage.OpenWALStore(path)
	if err != nil {
		t.Fatalf("reopen after the process died: %v", err)
	}
	defer s.Close()
	if _, err := s.Recover(); err != nil {
		t.Fatalf("recover: %v", err)
	}
	buf, err := s.Read(fuaDeathLBA)
	if err != nil {
		t.Fatalf("read LBA %d: %v", fuaDeathLBA, err)
	}
	if !bytes.Equal(buf, fuaDeathPayload()) {
		t.Fatalf("LBA %d after the process died differs from the FUA write that got GOOD", fuaDeathLBA)
	}
}

// The child: create the store, FUA-write one block through the iSCSI
// handler, report the status, then block until killed.
func TestISCSIFUAWriteSurvivesProcessDeathChild(t *testing.T) {
	path := os.Getenv("FUA_DEATH_STORE")
	if path == "" {
		t.Skip("run by TestISCSIFUAWriteSurvivesProcessDeath")
	}
	// The child only blocks until the parent kills it: a bounded wait on a
	// channel nothing closes, with a budget far beyond the parent's kill.
	killed := func() {
		ctx, cancel := waits.Deadline(t, context.Background(), 2*time.Minute)
		defer cancel()
		_ = waits.Closed(ctx, "the parent kills the child", make(chan struct{}))
	}
	s, err := storage.CreateWALStore(path, 64, 4096)
	if err != nil {
		os.Stdout.WriteString("FUA-CREATE-FAILED " + err.Error() + "\n")
		killed()
		return
	}
	id := frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1}
	backend := durable.NewStorageBackend(s, newStubView(healthyProj(id)), id)
	backend.SetOperational(true, "fua process death")
	h := iscsi.NewSCSIHandler(iscsi.HandlerConfig{Backend: backend, BlockSize: 4096, VolumeSize: 64 * 4096})
	var cdb [16]byte
	cdb[0], cdb[1] = iscsi.ScsiWrite10, 0x08 // FUA
	binary.BigEndian.PutUint32(cdb[2:6], fuaDeathLBA)
	binary.BigEndian.PutUint16(cdb[7:9], 1)
	r := h.HandleCommand(context.Background(), cdb, fuaDeathPayload())
	if r.Status == iscsi.StatusGood {
		os.Stdout.WriteString("FUA-GOOD\n")
	} else {
		os.Stdout.WriteString("FUA-NOT-GOOD " + r.Reason + "\n")
	}
	killed() // killed by the parent: no Close
}
