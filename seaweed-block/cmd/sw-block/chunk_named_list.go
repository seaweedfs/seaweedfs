package main

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// namedListed is one volume in named-list's answer. Error is set, and only
// Name beside it, when the record at the name cannot be read.
type namedListed struct {
	Name      string `json:"name"`
	ID        string `json:"id,omitempty"`
	State     string `json:"state,omitempty"`
	Gen       uint64 `json:"gen,omitempty"`
	Holder    string `json:"holder,omitempty"`
	SizeBytes uint64 `json:"size_bytes,omitempty"`
	Error     string `json:"error,omitempty"`
}

// namedListMax bounds one answer; --after goes on.
const namedListMax = 10000

// chunkNamedList: sw-block ops chunk named-list [--state S] [--after NAME]
// [--limit N] --chunk-filer host:port lists the named volumes in name order,
// from their records alone; nothing is written and the master is not called.
// "next" in the answer is the --after of the next page, absent at the end.
//
// A record that cannot be read is listed with its name and its error, also
// beside --state; the answer is printed and the exit is non-zero: the list is
// not whole. A volume listed as deleting is finished by named-delete with the
// id and generation of its row; to repeat a delete that is still at work does
// no harm.
func chunkNamedList(args []string, stdout, stderr io.Writer) int {
	c := newBCommand("named-list", 60*time.Second, stdout, stderr)
	var state, after string
	var limit int
	c.fs.StringVar(&state, "state", "", "only volumes in this state: live, detached, published, deleting or deleted")
	c.fs.StringVar(&after, "after", "", "go on after this name: the next of the page before")
	c.fs.IntVar(&limit, "limit", 1000, "the most volumes in one answer, 1 to 10000")
	var keep func(chunkstore.NamedRow) bool
	unreadable := 0
	exit := c.run(args, false, func() error {
		switch state {
		case "":
		case "live", layout.StateDetached, layout.StatePublished, layout.StateDeleting, layout.StateDeleted:
			keep = func(r chunkstore.NamedRow) bool { return namedStateWord(r.State) == state }
		default:
			return fmt.Errorf("--state %q: want live, detached, published, deleting or deleted", state)
		}
		if limit < 1 || limit > namedListMax {
			return fmt.Errorf("--limit %d: want 1 to %d", limit, namedListMax)
		}
		return nil
	}, func(ctx context.Context, cat *chunkstore.BCatalog) (any, error) {
		rows, next, err := cat.ListNamed(ctx, after, limit, keep)
		if err != nil {
			return nil, err
		}
		out := struct {
			Volumes    []namedListed `json:"volumes"`
			Unreadable int           `json:"unreadable,omitempty"`
			Next       string        `json:"next,omitempty"`
		}{Volumes: []namedListed{}, Next: next}
		for _, r := range rows {
			if r.Err != nil {
				unreadable++
				out.Volumes = append(out.Volumes, namedListed{Name: r.Name, Error: r.Err.Error()})
				continue
			}
			out.Volumes = append(out.Volumes, namedListed{Name: r.Name, ID: r.ID.String(), State: namedStateWord(r.State), Gen: r.Gen,
				Holder: r.Holder, SizeBytes: r.Geometry.SizeBytes})
		}
		out.Unreadable = unreadable
		return out, nil
	})
	if exit == 0 && unreadable > 0 {
		fmt.Fprintf(stderr, "sw-block ops chunk named-list: %d records cannot be read: the list is not whole\n", unreadable)
		return chunkExitFailed
	}
	return exit
}

func namedStateWord(state string) string {
	if state == layout.StateLive {
		return "live"
	}
	return state
}
