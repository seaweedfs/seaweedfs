package node

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// wholeName is what a disk's volumes are held under: diskFile.holder.
var wholeName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}:[0-9a-f]{16}$`)

// WholeName says whether name is one disk's and no other's.
func WholeName(name string) bool { return wholeName.MatchString(name) }

// HeldUnder is the holder in the record of a volume on the disk of that name.
func HeldUnder(name string) string { return name + "/r1" }

// BareName is the name that the volumes of a disk were held under before the
// number was in it.
func BareName(name string) string { id, _, _ := strings.Cut(name, ":"); return id }

// CheckDiskID and CheckArgs are what a start call is asked for.
func CheckDiskID(id string) error {
	if !diskIDForm.MatchString(id) {
		return fmt.Errorf("%q is no disk's id", id)
	}
	return nil
}

func CheckArgs(args []string) error {
	if _, bad := checkArgs(args); bad != nil {
		return errors.New(bad.detail)
	}
	return nil
}

// TargetList reads a server's answer to GET /list, for a plan of restores on
// its disk. Each disk in it has to be here: one that was not read can hide a wish.
func TargetList(b []byte, disk string) (l List, err error) {
	if err := json.Unmarshal(b, &l); err != nil {
		return l, err
	}
	if l.Server == "" {
		return l, errors.New("it is no answer to GET /list")
	}
	there := false
	for _, d := range l.Disks {
		if d.State != diskStates[""] {
			return l, fmt.Errorf("disk %s of server %s is %q: it can have a wish that is not in the list", d.ID, l.Server, d.State)
		}
		there = there || d.ID == disk
	}
	if !there {
		return l, fmt.Errorf("server %s has no disk %s", l.Server, disk)
	}
	return l, nil
}

// Seen is the number that a restore of the volume on disk names: 0 if the
// server does not know the volume, and that of a wish that says gone on this
// very disk. For all else that the server has of it there is no call: other.
func (l List) Seen(volume, disk string) (seen uint64, other *View) {
	for i, v := range l.Volumes {
		switch {
		case v.ID != volume:
		case v.Want == wantGone && v.Disk == disk && v.N > 0:
			return v.N, nil
		default:
			return 0, &l.Volumes[i]
		}
	}
	return 0, nil
}

// RestoreCall is the body of the start call that restores a volume on disk,
// for the volume as its record h shows it. The word that the old server is off
// is in it: who sends the call says it.
func RestoreCall(disk, name string, seen uint64, args []string, h layout.Head) (any, error) {
	history := h.History()
	c := startCall{Volume: h.VolumeID.String(), Seen: &seen, Disk: disk, Name: name, Args: args,
		Restore: &restore{At: h.Gen, History: &history, From: h.Holder, Fenced: layout.FencedOff}}
	return c, c.bad()
}
