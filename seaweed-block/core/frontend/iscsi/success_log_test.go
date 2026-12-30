package iscsi_test

import (
	"context"
	"errors"
	"log"
	"strings"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/iscsi"
)

// scsiLog is a log output that keeps the lines of the SCSI handler.
type scsiLog struct {
	mu    sync.Mutex
	lines []string
}

func (l *scsiLog) Write(line []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if strings.Contains(string(line), "iscsi: SCSI ") {
		l.lines = append(l.lines, string(line))
	}
	return len(line), nil
}

func (l *scsiLog) take() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	taken := strings.Join(l.lines, "")
	l.lines = nil
	return taken
}

type failingWrites struct{ *fuaBackend }

func (failingWrites) Write(context.Context, int64, []byte) (int, error) {
	return 0, errors.New("write failed")
}

// A WRITE or SYNCHRONIZE CACHE that succeeds logs nothing: a line per command
// grows the log at the rate of the guest. One that fails or is refused logs why.
func TestISCSISuccessfulWriteAndSyncAreNotLogged(t *testing.T) {
	logged := &scsiLog{}
	previous := log.Writer()
	log.SetOutput(logged)
	t.Cleanup(func() { log.SetOutput(previous) })

	good, noSync := newFUABackend(nil), newFUABackend(errors.New("fsync failed"))
	noWrite := failingWrites{newFUABackend(nil)}
	outOfRange := fuaWriteCDB(0x2a, false)
	outOfRange[2] = 0xff
	for _, c := range []struct {
		name string
		on   frontend.Backend
		cdb  [16]byte
		data int
		want string // in the log; empty: the command succeeds and logs nothing
	}{
		{"WRITE(10)", good, fuaWriteCDB(0x2a, false), 512, ""},
		{"WRITE(10) FUA", good, fuaWriteCDB(0x2a, true), 512, ""},
		{"WRITE(16)", good, fuaWriteCDB(0x8a, false), 512, ""},
		{"WRITE(16) FUA", good, fuaWriteCDB(0x8a, true), 512, ""},
		{"SYNCHRONIZE CACHE(10)", good, [16]byte{iscsi.ScsiSyncCache10}, 0, ""},
		{"SYNCHRONIZE CACHE(16)", good, [16]byte{iscsi.ScsiSyncCache16}, 0, ""},
		{"a WRITE that fails", noWrite, fuaWriteCDB(0x2a, false), 512, "backend.Write FAILED"},
		{"a WRITE FUA whose sync fails", noSync, fuaWriteCDB(0x2a, true), 512, "backend.Sync FAILED"},
		{"a SYNCHRONIZE CACHE that fails", noSync, [16]byte{iscsi.ScsiSyncCache10}, 0, "backend.Sync FAILED"},
		{"a WRITE past the end", good, outOfRange, 512, "WRITE rejected (LBA out of range)"},
		{"a WRITE with too little data", good, fuaWriteCDB(0x2a, false), 100, "WRITE rejected (short dataOut)"},
	} {
		h := iscsi.NewSCSIHandler(iscsi.HandlerConfig{Backend: c.on})
		r := h.HandleCommand(context.Background(), c.cdb, make([]byte, c.data))
		if err := r.AsError(); (err == nil) != (c.want == "") {
			t.Errorf("%s: %v", c.name, err)
		}
		if got := logged.take(); c.want == "" && got != "" || !strings.Contains(got, c.want) {
			t.Errorf("%s logged %q, want %q", c.name, got, c.want)
		}
	}
}
