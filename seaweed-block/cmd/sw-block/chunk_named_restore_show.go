package main

import (
	"context"
	"fmt"
	"io"
	"sort"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// namedRestoreShowAnswer is the answer of sw-block ops chunk
// named-restore-show: what a named volume's record shows before a restore.
type namedRestoreShowAnswer struct {
	Outcome            string   `json:"outcome"`
	Name               string   `json:"name"`
	ID                 string   `json:"id"`
	State              string   `json:"state"`
	Gen                uint64   `json:"gen"`
	History            uint64   `json:"history"`
	Holder             string   `json:"holder,omitempty"`
	Epoch              uint64   `json:"epoch,omitempty"`
	CopyID             string   `json:"copy_id,omitempty"`
	EndpointData       string   `json:"endpoint_data,omitempty"`
	EndpointControl    string   `json:"endpoint_control,omitempty"`
	Position           uint64   `json:"position"`
	Root               string   `json:"root,omitempty"`
	RootStamp          string   `json:"root_stamp"`
	Snapshots          []string `json:"snapshots"`
	GivesUp            string   `json:"a_restore_gives_up,omitempty"`
	StartByNameInstead string   `json:"start_by_name_instead,omitempty"`
	ColdBoot           string   `json:"cold_boot,omitempty"`
	FenceStatement     string   `json:"fence_statement,omitempty"`
	RestoreArgs        string   `json:"restore_args,omitempty"`
	Instead            string   `json:"instead,omitempty"`
}

// The show's sentences. The cold-boot sentence is also the volume process's.
const (
	namedRestoreColdBoot    = "after a restore the guest must COLD BOOT: no memory image of it is valid"
	namedRestoreStartByName = "if the holder's host and its local copy are intact, START THE VOLUME BY NAME there: it restarts on its own copy and nothing is given up; a copy that seems to be missing may only be out of sight: " + layout.WhereACopyMayBe + "; a restore is only for a host or a disk that is lost, or a local copy with a known fault"
	namedRestoreFence       = "state --restore-fenced only AFTER the old holder is fenced: off (its machine is powered off and stays off, or its process has exited and is kept from restarting) or links (its links to the guests and to the store are both cut and stay cut until its process has exited and is kept from restarting); the product cannot check the statement: if it is false there are two writers and the loss has no bound"
)

// chunkNamedRestoreShow: sw-block ops chunk named-restore-show --name n
// --chunk-filer host:port shows what the named volume's record says before
// an operator's restore (Block 1.2). It is a READ, with no master:
// it writes nothing. On a live record it prints the record (id, generation,
// history, the holder's host, epoch and copy id, the endpoint, the protected
// position, the current root and its stamp (its writer's clock, not the
// store's), the snapshots), in words what a restore gives up, when to
// start the volume by name instead, and the exact restore arguments. On a
// record that is not live it says which command applies instead.
func chunkNamedRestoreShow(args []string, stdout, stderr io.Writer) int {
	c := newBCommand("named-restore-show", 30*time.Second, stdout, stderr)
	var name string
	c.fs.StringVar(&name, "name", "", "the named volume's name")
	return c.run(args, false, func() error {
		if _, err := layout.NamedRecordEntry(name); err != nil {
			return fmt.Errorf("--name: %w", err)
		}
		return nil
	}, func(ctx context.Context, cat *chunkstore.BCatalog) (any, error) {
		s, err := cat.ShowNamedRestore(ctx, name)
		if err != nil {
			return nil, err
		}
		return namedRestoreShown(name, s), nil
	})
}

// namedRestoreShown builds the answer from what was read.
func namedRestoreShown(name string, s chunkstore.NamedRestoreShow) namedRestoreShowAnswer {
	h := s.Head
	state := h.State
	if state == layout.StateLive {
		state = "live"
	}
	ep := h.Endpoint()
	out := namedRestoreShowAnswer{Outcome: "SHOWN", Name: name, ID: h.VolumeID.String(), State: state, Gen: h.Gen, History: h.History(),
		Holder: h.Holder, Epoch: h.Epoch, CopyID: h.ClaimID, EndpointData: ep.Data, EndpointControl: ep.Control,
		Position: h.Position, RootStamp: s.RootStamp(), Snapshots: []string{}}
	if h.Current != nil {
		out.Root = h.Current.String()
	}
	for snap := range h.Snapshots {
		out.Snapshots = append(out.Snapshots, snap)
	}
	sort.Strings(out.Snapshots)
	switch h.State {
	case layout.StateLive:
		out.GivesUp = fmt.Sprintf("a restore serves the image protected at position %d and gives up ALL acknowledged writes of the holder after it: no bound is promised", h.Position)
		out.StartByNameInstead = namedRestoreStartByName
		out.ColdBoot = namedRestoreColdBoot
		out.FenceStatement = namedRestoreFence
		r := layout.Restore{At: layout.At{VolumeID: h.VolumeID, Gen: h.Gen}, History: h.History(), OldHolder: h.Holder, Fenced: "<off|links>"}
		out.RestoreArgs = fmt.Sprintf("blockvolume --named-volume %s %s --durable-root <a fresh root>", name, r.Args())
	case layout.StateDetached:
		out.Instead = fmt.Sprintf("the volume is paused, not held: start it by name with --at %s,%d; nothing is given up and nothing is restored", h.VolumeID, h.Gen)
	case layout.StatePublished:
		out.Instead = "a published image is not restored: start a new volume from it (named-start-from)"
	default:
		out.Instead = "the volume is being deleted or is deleted: there is nothing to restore"
	}
	return out
}
