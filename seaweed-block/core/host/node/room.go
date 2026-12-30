package node

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/bits"
	"strconv"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// A volume that is new on a data disk is taken only if the disk holds it with all
// others in full: the sum counts the WISHES on the disk, with the size that each
// has from its volume's record, and neither files nor the room that is free, which
// guests change at any time. The wish is the reservation: it is on the disk before
// the process that could make a file. docs/operations-manual.md has the rule.

const (
	sizeArg      = "--expect-size-bytes" // in the wish; the volume's process compares it with the record
	besideASize  = 64 << 20              // what a volume takes beside its size: its log
	recordWaits  = 10 * time.Second      // for one reading of a volume's record
	reserveLeast = 5 << 30               // and reservePart of the disk, if the set-up has no reserve_bytes
	reservePart  = 3                     // percent
)

// RecordOf reads a named volume's record in the store, once. layout.ErrHeadAbsent:
// the name has none.
type RecordOf func(ctx context.Context, filer, chunkPath, name string) (layout.Head, error)

func (n *Node) readRecord(ctx context.Context, name string) (layout.Head, error) {
	ctx, cancel := context.WithTimeout(ctx, recordWaits)
	defer cancel()
	return n.recordOf(ctx, n.setup.Filer, n.setup.ChunkPath, name)
}

// sizeOfNew asks the record of a volume that is new here for its size, and whether
// the call names what the record shows: the two rules by which the volume's process
// opens it. A wish that the record refuses would keep room for good, because no copy
// comes of it.
func (n *Node) sizeOfNew(ctx context.Context, c startCall) (uint64, *no) {
	h, err := n.readRecord(ctx, c.Name)
	g, born := h.Birth()
	switch {
	case errors.Is(err, layout.ErrHeadAbsent):
		return 0, nof("no_record", "the store has no record of the name %q", c.Name)
	case err == nil && (!born || g.SizeBytes == 0):
		err = fmt.Errorf("%w: it has no size", layout.ErrMalformed)
		fallthrough
	case err != nil:
		return 0, nof("store_unavailable", "the record of %q, which has the volume's size, cannot be read: %v; nothing was written", c.Name, err)
	case h.VolumeID.String() != c.Volume:
		return 0, nof("another_volume", "the name %q is of volume %s", c.Name, h.VolumeID)
	}
	shows := fmt.Sprintf("the record of %q is %s, generation %d, history %d, held by %q", c.Name, layout.StateName(h.State), h.Gen, h.History(), h.Holder)
	if r := c.Restore; r != nil {
		if !layout.RestoreMatches(h, layout.Restore{At: layout.At{VolumeID: h.VolumeID, Gen: r.At}, History: *r.History, OldHolder: r.From, Fenced: r.Fenced}) {
			return 0, nof("not_at_restore", "%s; the restore names generation %d, history %d, held by %q. Nothing was written here, and an earlier restore can still land. Read the record, and that the old server is off again, and make a new plan", shows, r.At, *r.History, r.From)
		}
	} else if !layout.AtMatches(h, layout.At{VolumeID: h.VolumeID, Gen: c.At}) {
		return 0, nof("not_at_version", "%s; a volume that is new here starts only from a record that is detached at the generation of the call, %d. Nothing was written: read the record again", shows, c.At)
	}
	return g.SizeBytes, nil
}

// size is what the wish says, 0 if it says nothing: it was written before this rule.
func (w wish) size() uint64 {
	size, _ := strconv.ParseUint(w.arg(sizeArg), 10, 63)
	return size
}

func plus(a, b uint64) uint64 {
	if sum, over := bits.Add64(a, b, 0); over == 0 {
		return sum
	}
	return ^uint64(0)
}

// booking is the room of a new volume from the look at the sum until its wish is
// written: it lives as its ports in Node.given do.
type booking struct {
	disk string
	size uint64
}

// room says whether a new volume fits on a disk; with Node.mu. usable is the size
// of its file system without what only root may take. A volume that comes back after
// its copy was removed is counted once.
func (n *Node) room(id, disk string, size, usable uint64) *no {
	d := n.disks[disk]
	if d == nil {
		return nof("disk_not_known", "disk %s was not looked at yet", disk)
	}
	if bad := cmp.Or(d.bad, d.unread); bad != nil {
		return nof(bad.reason, "%s; what the disk's volumes may take is not all known, so it gets no new one", bad.detail)
	}
	if d.unsettled() {
		return nof("at_work", "it is not known yet that all removed copies on disk %s are gone for good; until then it takes no new copy", disk)
	}
	reserve := plus(reserveLeast, usable/100*reservePart)
	if n.setup.Reserve != nil {
		reserve = *n.setup.Reserve
	}
	sum := plus(reserve, plus(size, besideASize))
	for other, size := range d.sizes {
		if other == id {
			continue
		}
		if size == 0 {
			return nof("size_unknown", "the wish of volume %s on disk %s has no size, so it is not known what the disk's volumes may take; the disk gets no new one until the copy of that volume is removed", other, disk)
		}
		sum = plus(sum, plus(size, besideASize))
	}
	for other, a := range n.booked {
		if _, there := d.sizes[other]; !there && other != id && a.disk == disk {
			sum = plus(sum, plus(a.size, besideASize))
		}
	}
	if sum > usable {
		return nof("no_room", "with this volume the volumes of disk %s may take %d bytes, the reserve of %d in it, and its file system has %d: take another server", disk, sum, reserve, usable)
	}
	return nil
}
