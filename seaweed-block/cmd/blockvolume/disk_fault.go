package main

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
	"github.com/seaweedfs/seaweed-block/core/host/hold"
)

// diskFaults takes the first fault of a managed volume's local disk from the
// store and brings it to the end of the process: stop, hold, news.
type diskFaults struct {
	gate   frontend.FaultGate
	target atomic.Pointer[nvme.Target] // nil while there is none
	exits  *processExit
	record hold.Record // all but the time and the fault
}

func newDiskFaults(f flags, exits *processExit) *diskFaults {
	boot, _ := os.ReadFile("/proc/sys/kernel/random/boot_id")
	d := &diskFaults{exits: exits, record: hold.Record{Format: 1, Volume: f.wishID.String(), Name: f.namedVolume, Wish: f.wishNumber, Boot: strings.TrimSpace(string(boot))}}
	if f.disk != nil {
		d.record.Disk = f.disk.id
	}
	return d
}

// met is the store's OnFault. The call that met the fault goes on only when the
// fault is written down; else it stays here until the process is gone.
func (d *diskFaults) met(err error) {
	d.gate.Close()
	r := d.record
	r.Time, r.Operation, r.Error = time.Now().UTC(), "write or sync", err.Error()
	var p *fs.PathError
	if errors.As(err, &p) {
		r.Operation = p.Op
	}
	if !d.exits.diskFault(faultEnd{write: func() error { return hold.Write(holdDir, r) }, told: d.gate.Told, cut: d.cut}) {
		select {}
	}
}

func (d *diskFaults) cut() {
	if t := d.target.Load(); t != nil {
		t.CutConnections()
	}
}

// checkHold refuses a start under the manager while a hold is there, in any boot.
func (f *flags) checkHold() *workspaceExit {
	if f.wishFile == "" {
		return nil
	}
	r, err := hold.Look(holdDir, f.wishID.String())
	switch {
	case err != nil:
		return &workspaceExit{code: exitWorkspaceRetry, reason: "hold_unknown",
			detail: fmt.Sprintf("nobody can say if the volume is held after a disk fault: %v; nothing was opened or created", err)}
	case r != nil:
		return &workspaceExit{code: exitWorkspaceSuperseded, reason: "held",
			detail: fmt.Sprintf("the volume's disk %q failed at %s (%s: %s); nothing was opened; it stays closed until a person looked at the disk and called release-hold", r.Disk, r.Time.Format(time.RFC3339), r.Operation, r.Error)}
	}
	return nil
}
