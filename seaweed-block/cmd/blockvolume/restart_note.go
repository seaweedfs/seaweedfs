package main

import (
	"cmp"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
)

// restartNote is one volume's note. It lies beside the volume's lock, and all of
// this runs while the process holds that.
type restartNote struct {
	on   bool // --restart-note
	path string
	text []byte // as it was at the start
	why  error  // there is no text
}

// take takes the note away before the store is opened, and keeps it if this process
// may use it. EVERY start does it: a note that stays while another process serves
// would speak again after that one was killed. So an error ends the start.
func (n *restartNote) take(locks, volumeID string) error {
	locks = cmp.Or(locks, durable.HostVolumeLockDir)
	n.path = filepath.Join(locks, volumeID+".note")
	if n.on {
		if n.why = inMemory(locks); n.why == nil {
			n.text, n.why = os.ReadFile(n.path)
		}
	}
	for _, path := range []string{n.path, n.path + ".new"} {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("the note of the process before cannot be taken away: %w", err)
		}
	}
	return nil
}

// use gives the note to the target, which has its rights and has not started.
func (n *restartNote) use(t *nvme.Target, nextWrite uint64) {
	if !n.on {
		return
	}
	why := n.why
	if why == nil {
		why = t.GoOn(n.text, nextWrite)
	}
	n.text = nil
	if why != nil {
		fmt.Fprintf(os.Stderr, "blockvolume: restart: no note, the right has ended: %v\n", why)
		return
	}
	fmt.Fprintf(os.Stderr, "blockvolume: restart: note taken, right %s goes on\n", t.Right().Right)
}

// leave is the last step of a clean end. The rename is the point where the right
// goes over to the next process.
func (n *restartNote) leave(t *nvme.Target, nextWrite uint64) {
	text, err := t.RestartNote(nextWrite)
	if err == nil && text == nil {
		return
	}
	if err == nil {
		err = inMemory(filepath.Dir(n.path)) // a note on a disk could outlive a loss of power
	}
	if err == nil {
		if err = os.WriteFile(n.path+".new", text, 0o600); err == nil {
			err = os.Rename(n.path+".new", n.path)
		}
		if err != nil {
			_ = os.Remove(n.path + ".new")
		}
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "blockvolume: restart: no note is left, the right ends with this process: %v\n", err)
	}
}
