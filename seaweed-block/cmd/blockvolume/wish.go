package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
)

// A process that is started for ONE NUMBER of a wish. The wish is a file that
// says what is wanted of a named volume: its number, "run" or "stopped", and
// the volume's arguments. The process reads it twice. The first reading gives
// the arguments, and so the volume whose lock is taken; the second one, under
// that lock and before anything is made, decides. Without a position of the
// record on the command line such a start only restarts the copy that is here.

// guardDir is on a memory file system: a reboot clears it.
const guardDir = "/run/sw-block/guard"

// holdDir is on another file system than the volumes' data (package hold).
var holdDir = "/var/lib/sw-block/holds"

// hostSetupFile is there on a server where `sw-block host` starts the volumes.
var hostSetupFile = "/etc/sw-block/host.json"

// byHand: a named volume without a wish, on a server with `sw-block host`.
func (f *flags) byHand() (bool, error) {
	if f.namedVolume == "" || f.wishFile != "" {
		return false, nil
	}
	_, err := os.Lstat(hostSetupFile)
	return !errors.Is(err, os.ErrNotExist), err
}

// startedByHand refuses a named volume's start without a wish on such a server:
// a volume beside its one starter would have a wish that says something else.
func (f *flags) startedByHand() *workspaceExit {
	byHand, err := f.byHand()
	if !byHand {
		return nil
	}
	return &workspaceExit{code: exitWorkspaceSuperseded, reason: "started_by_hand",
		detail: fmt.Sprintf("%s is there (error: %v): on this server only `sw-block host` starts named volumes; nothing was opened or created", hostSetupFile, err)}
}

var (
	errWishUnknown       = errors.New("the wish could not be read")
	errWishNotUnderstood = errors.New("the wish is not understood")
	errWishChanged       = errors.New("the wish is another one than this start's")
)

// besideWish are the only flags that a command line has beside a wish, and the
// only ones that a wish does not have.
var besideWish = []string{"wish", "wish-number", "disk-root", "disk-permit", "at", "restore", "restore-from", "restore-fenced"}

type wish struct {
	N    *uint64  `json:"n"`
	Want string   `json:"want"`
	Args []string `json:"args"`
	Boot string   `json:"boot"` // for the program that writes it; a wish that differs only here is the same
}

func readWish(file string) (wish, error) {
	b, err := os.ReadFile(file)
	if err != nil {
		return wish{}, fmt.Errorf("%w: %w", errWishUnknown, err)
	}
	var w wish
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if err := d.Decode(&w); err != nil {
		return wish{}, fmt.Errorf("%w: %s: %w", errWishNotUnderstood, file, err)
	}
	if _, err := d.Token(); !errors.Is(err, io.EOF) {
		return wish{}, fmt.Errorf("%w: %s: there is more after it", errWishNotUnderstood, file)
	}
	if w.N == nil || w.Args == nil || (w.Want != "run" && w.Want != "stopped" && w.Want != "gone") {
		return wish{}, fmt.Errorf("%w: %s: it needs a number n, args, and want: run, stopped or gone (%q)", errWishNotUnderstood, file, w.Want)
	}
	return w, nil
}

// wishFlags is the first reading: f gets the arguments of the wish that the
// parsed command line names. Nothing is decided by it.
func wishFlags(f *flags, fs *flag.FlagSet) error {
	given := map[string]bool{}
	fs.Visit(func(fl *flag.Flag) { given[fl.Name] = true })
	if !given["wish"] && !given["wish-number"] {
		return nil
	}
	if !given["wish"] || !given["wish-number"] || f.wishFile == "" {
		return errors.New("--wish and --wish-number are given together")
	}
	for name := range given {
		if !slices.Contains(besideWish, name) {
			return fmt.Errorf("--%s is not given beside --wish: it belongs into the wish", name)
		}
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("%q is no flag", fs.Arg(0))
	}
	w, err := readWish(f.wishFile)
	if err != nil {
		return err
	}
	name, _ := strings.CutSuffix(filepath.Base(f.wishFile), ".json")
	if f.wishID, err = layout.ParseVolumeID(name); err != nil {
		return fmt.Errorf("%w: %s: its name is not <volume id>.json: %w", errWishNotUnderstood, f.wishFile, err)
	}
	if w.Want == "gone" { // it has not the arguments of a process
		return fmt.Errorf("%w: it has number %d and wants %q; this start is for number %d", errWishChanged, *w.N, w.Want, f.wishNumber)
	}
	f.wishArgs = w.Args

	inWish := flag.NewFlagSet("wish", flag.ContinueOnError)
	inWish.SetOutput(io.Discard)
	fs.VisitAll(func(fl *flag.Flag) {
		if !slices.Contains(besideWish, fl.Name) && fl.Name != "version" {
			inWish.Var(fl.Value, fl.Name, fl.Usage)
		}
	})
	if err := inWish.Parse(w.Args); err != nil {
		return fmt.Errorf("%w: %s: its arguments: %w", errWishNotUnderstood, f.wishFile, err)
	}
	if inWish.NArg() > 0 || f.namedVolume == "" {
		return fmt.Errorf("%w: %s: its arguments name no volume, or have a word that is no flag", errWishNotUnderstood, f.wishFile)
	}
	return fs.Parse(w.Args) // the same values again: now fs knows them as given
}

// restartOnly: started by a wish and with no position of the record.
func (f *flags) restartOnly() bool {
	return f.wishFile != "" && f.namedAt == "" && f.namedRestoreVersion == ""
}

// checkWish is the second reading, the one that decides.
func (f *flags) checkWish() error {
	if f.wishFile == "" {
		return nil
	}
	w, err := readWish(f.wishFile)
	switch {
	case err != nil:
		return err
	case *w.N != f.wishNumber || w.Want != "run":
		return fmt.Errorf("%w: it has number %d and wants %q; this start is for number %d", errWishChanged, *w.N, w.Want, f.wishNumber)
	case !slices.Equal(w.Args, f.wishArgs):
		return fmt.Errorf("%w: its arguments were changed during this start", errWishChanged)
	}
	return nil
}

// wishExit is the exit of a start that its wish or the volume's guard refuses;
// nil for any other error.
func wishExit(err error) *workspaceExit {
	switch {
	case errors.Is(err, errWishUnknown):
		return &workspaceExit{code: exitWorkspaceRetry, reason: "wish_unknown", detail: err.Error() + "; nothing was opened or created"}
	case errors.Is(err, errWishNotUnderstood):
		return &workspaceExit{code: exitWorkspaceSuperseded, reason: "wish_not_understood", detail: err.Error() + "; nothing was opened or created"}
	case errors.Is(err, errWishChanged):
		return &workspaceExit{code: exitWorkspaceSuperseded, reason: "wish_changed", detail: err.Error() + "; nothing was opened or created"}
	case errors.Is(err, durable.ErrGuardUnknown):
		return &workspaceExit{code: exitWorkspaceRetry, reason: "guard_unknown", detail: err.Error() + "; nothing was opened or created"}
	case errors.Is(err, durable.ErrUncleanEnd):
		return &workspaceExit{code: exitWorkspaceSuperseded, reason: "unclean_end",
			detail: err.Error() + "; nothing was opened; the volume stays closed on this host until the host is rebooted"}
	}
	return nil
}
