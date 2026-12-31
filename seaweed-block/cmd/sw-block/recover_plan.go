package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/host/node"
	"github.com/seaweedfs/seaweed-block/core/ops"
)

const planFormat = 1

// recoverPlan is the file between the two steps: the calls as the records were
// read in the first one, and what the caller said about the names.
type recoverPlan struct {
	Format int               `json:"format"`
	ReadAt string            `json:"read_at"`
	Holder []string          `json:"holders"`
	Named  bool              `json:"names_from_take_disk"`
	Server string            `json:"server"` // whose list the calls' numbers are from
	Calls  []json.RawMessage `json:"calls"`
	Sum    string            `json:"sum"` // of all before it
}

type recoverVolume struct {
	Name     string `json:"name"`
	ID       string `json:"id,omitempty"`
	Gen      uint64 `json:"gen,omitempty"`
	History  uint64 `json:"history"`
	Holder   string `json:"holder,omitempty"`
	Position uint64 `json:"position"`
	Size     uint64 `json:"size_bytes,omitempty"`
	Error    string `json:"error,omitempty"`
}

// recoverOnTarget is a volume that the target has in another way than gone from
// the disk of the plan.
type recoverOnTarget struct {
	Name  string `json:"name"`
	ID    string `json:"id"`
	Disk  string `json:"disk"`
	N     uint64 `json:"n"`
	State string `json:"state"`
}

type recoverHolder struct {
	Holder  string `json:"holder"`
	Volumes int    `json:"volumes"`
}

type recoverPlanned struct {
	Outcome    string            `json:"outcome"`
	ReadAt     string            `json:"read_at"`
	Server     string            `json:"server"`
	Volumes    []recoverVolume   `json:"volumes"`
	NoArgs     []recoverVolume   `json:"no_args,omitempty"`
	OnTarget   []recoverOnTarget `json:"on_target,omitempty"`
	OldName    []recoverVolume   `json:"old_name,omitempty"`
	NotRead    []recoverVolume   `json:"not_read,omitempty"`
	NotThere   []string          `json:"not_there,omitempty"`
	Others     []recoverHolder   `json:"others,omitempty"`
	TotalBytes uint64            `json:"total_bytes"`
	GivesUp    string            `json:"a_restore_gives_up,omitempty"`
	Next       string            `json:"next"`
}

const (
	planNames = "a program before 1.3 takes any --server-id, also one that was typed by hand and looks like a disk's whole name, and a record does not show which it is"
	planList  = "THIS IS A LIST AND NO PLAN: " + planNames + ". If this store has no such name, make a new plan with --names-from-take-disk; else restore each volume by its own name, after you have found out on which server its copy is (named-restore-show)"
	planNext  = "NOW read that the old server is switched off, not hibernated, and that nothing starts it again. Then: recover-plan --from FILE --checked-off. You have said that no name in this store was typed by hand: " + planNames
	planLoss  = "each restore serves the image at the volume's position and gives up ALL acknowledged writes after it: no bound is promised"

	planBefore = "--checked-off is your word and no fence: the old server stays off until the last restore has landed. That no holder's name was typed by hand is your word too. " +
		"The records are not read again: if a volume was opened since, its call answers not_at_restore, and another_number if something changed for it on the target. Then throw this plan away and make a new one; never change a number. " +
		"There is no cancel: a restore that was sent can land later, also after a stop. Send each call to /start of sw-block host on the server that is named here"
	planAfter = "If this run breaks off, a new plan does not show the volumes that are restored already. On every target read list: what shall run and does not serve is not finished; start it THERE with again. Keep the plan: a record does not show what was given up"
)

// chunkRecoverPlan: sw-block ops chunk recover-plan makes the start calls that
// restore the volumes of a lost server, in two steps, so that the word "it is
// off" comes after the reading of the records.
//
//	--holder ID:NUMBER ... --to-disk D --target-list FILE --volumes FILE --out FILE [--names-from-take-disk]
//	--from FILE --checked-off
//
// The first reads the records and writes the plan. The second prints the calls
// from it and asks the store nothing. Neither writes to the store.
func chunkRecoverPlan(args []string, stdout, stderr io.Writer) int {
	if slices.ContainsFunc(args, func(a string) bool {
		word, _, _ := strings.Cut(a, "=")
		return word == "--from" || word == "-from" // "from" alone is a value, as a file's name
	}) {
		return recoverPlanCalls(args, stdout, stderr)
	}
	return recoverPlanMake(args, stdout, stderr)
}

func recoverPlanMake(args []string, stdout, stderr io.Writer) int {
	c := newBCommand("recover-plan", 60*time.Second, stdout, stderr)
	var holders []string
	var disk, out, volumes, list string
	var named, off bool
	c.fs.Func("holder", "the whole name of a disk of the lost server, ID:NUMBER, as take-disk and list tell it; repeat it for each disk", func(s string) error {
		if s == "" || strings.ContainsAny(s, "/ ") || slices.Contains(holders, s) {
			return errors.New("want a disk's name, each one time")
		}
		holders = append(holders, s)
		return nil
	})
	c.fs.StringVar(&disk, "to-disk", "", "the id of the disk that gets the volumes")
	c.fs.StringVar(&list, "target-list", "", "a file with the answer to GET /list of sw-block host on the server of that disk")
	c.fs.StringVar(&volumes, "volumes", "", `a file with the arguments of the volumes' starts, in the order in which they shall come back: [{"id":"VOLUME ID","args":["--nvme-subsysnqn","..."]}]`)
	c.fs.StringVar(&out, "out", "", "the plan's file; it must not be there yet")
	c.fs.BoolVar(&named, "names-from-take-disk", false, "your word that no holder's name in this store was typed by hand in the form of a disk's whole name; without it the plan is a list")
	c.fs.BoolVar(&off, "checked-off", false, "only with --from")
	var given []plannedArgs
	var target node.List
	open := 0
	exit := c.run(args, false, func() (err error) {
		switch {
		case off:
			return errors.New("--checked-off goes with --from alone: first make the plan, then read that the server is off")
		case len(holders) == 0:
			return errors.New("--holder is needed")
		case out == "":
			return errors.New("--out is needed")
		case volumes == "":
			return errors.New("--volumes is needed")
		case list == "":
			return errors.New("--target-list is needed: a volume that was on the target before has a number there")
		}
		if err := node.CheckDiskID(disk); err != nil {
			return fmt.Errorf("--to-disk: %w", err)
		}
		if _, err := os.Lstat(out); err == nil {
			return fmt.Errorf("--out: %s exists", out)
		}
		if given, err = readPlannedArgs(volumes); err != nil {
			return fmt.Errorf("--volumes: %w", err)
		}
		b, err := os.ReadFile(list)
		if err == nil {
			target, err = node.TargetList(b, disk)
		}
		if err != nil {
			return fmt.Errorf("--target-list: %w", err)
		}
		return nil
	}, func(ctx context.Context, cat *chunkstore.BCatalog) (any, error) {
		at := time.Now().UTC().Format(time.RFC3339)
		var rows []chunkstore.NamedRow
		for after := ""; ; {
			page, next, err := cat.ListNamed(ctx, after, namedListMax, nil)
			if err != nil {
				return nil, err
			}
			if rows = append(rows, page...); next == "" {
				break
			}
			after = next
		}
		a, calls, err := planRows(rows, holders, disk, target, given)
		if err != nil {
			return nil, err
		}
		a.ReadAt, a.Server, a.Next = at, target.Server, planNext
		if !named {
			a.Next, calls = planList, nil
		}
		open = len(a.NoArgs) + len(a.OnTarget) + len(a.OldName) + len(a.NotRead) + len(a.NotThere)
		return a, writePlan(out, recoverPlan{Format: planFormat, ReadAt: at, Holder: holders, Named: named, Server: target.Server, Calls: calls})
	})
	if exit == 0 && open > 0 {
		fmt.Fprintf(stderr, "sw-block ops chunk recover-plan: %d volumes or names have no call: no_args, on_target, old_name, not_read, not_there\n", open)
		return chunkExitFailed
	}
	return exit
}

// planRows sorts the records. A call is only for a live one whose holder is a
// given whole name to the letter, whose arguments are given for its id, and
// that the target does not have, or has as gone from this disk.
func planRows(rows []chunkstore.NamedRow, holders []string, disk string, target node.List, given []plannedArgs) (a recoverPlanned, calls []json.RawMessage, err error) {
	a = recoverPlanned{Outcome: "PLANNED", Volumes: []recoverVolume{}, GivesUp: planLoss}
	whole, bare, seen := map[string]string{}, map[string][]string{}, map[string]bool{}
	for _, name := range holders {
		if node.WholeName(name) {
			whole[node.HeldUnder(name)] = name
			name = node.BareName(name)
		}
		bare[node.HeldUnder(name)] = append(bare[node.HeldUnder(name)], name)
	}
	lost, others := map[string]chunkstore.NamedRow{}, map[string]int{}
	for _, r := range rows {
		switch v := recoverVolumeOf(r); {
		case r.Err != nil:
			a.NotRead = append(a.NotRead, v)
		case r.State != layout.StateLive:
		case whole[r.Holder] != "":
			seen[whole[r.Holder]] = true
			lost[v.ID] = r
		case bare[r.Holder] != nil:
			seen[r.Holder] = true
			a.OldName = append(a.OldName, v)
		default:
			others[r.Holder]++
		}
	}
	for _, g := range given {
		r, ok := lost[g.ID]
		if !ok {
			continue
		}
		delete(lost, g.ID)
		number, other := target.Seen(g.ID, disk)
		if other != nil {
			a.OnTarget = append(a.OnTarget, recoverOnTarget{r.Name, g.ID, other.Disk, other.N, other.State})
			continue
		}
		call, err := node.RestoreCall(disk, r.Name, number, g.Args, r.Head)
		if err != nil {
			return a, nil, fmt.Errorf("volume %s: %w", r.Name, err)
		}
		b, err := json.Marshal(call)
		if err != nil {
			return a, nil, err
		}
		calls = append(calls, b)
		a.Volumes = append(a.Volumes, recoverVolumeOf(r))
		a.TotalBytes += r.Geometry.SizeBytes
	}
	for _, r := range rows { // what is left, in the order of the names
		if _, ok := lost[r.ID.String()]; ok && r.Err == nil {
			a.NoArgs = append(a.NoArgs, recoverVolumeOf(r))
		}
	}
	for _, name := range holders {
		if !seen[name] && !seen[node.HeldUnder(node.BareName(name))] {
			a.NotThere = append(a.NotThere, name)
		}
	}
	for h, n := range others {
		a.Others = append(a.Others, recoverHolder{h, n})
	}
	slices.SortFunc(a.Others, func(x, y recoverHolder) int { return strings.Compare(x.Holder, y.Holder) })
	return a, calls, nil
}

func recoverVolumeOf(r chunkstore.NamedRow) recoverVolume {
	if r.Err != nil {
		return recoverVolume{Name: r.Name, Error: r.Err.Error()}
	}
	return recoverVolume{Name: r.Name, ID: r.ID.String(), Gen: r.Gen, History: r.Head.History(), Holder: r.Holder, Position: r.Head.Position, Size: r.Geometry.SizeBytes}
}

// plannedArgs are the arguments of one volume's start. They go with the id: a
// name can be another volume's by now.
type plannedArgs struct {
	ID   string   `json:"id"`
	Args []string `json:"args"`
}

func readPlannedArgs(file string) (list []plannedArgs, err error) {
	b, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	if err := strictJSON(b, &list); err != nil {
		return nil, err
	}
	ids := map[string]bool{}
	for _, v := range list {
		id, err := layout.ParseVolumeID(v.ID)
		if err != nil {
			return nil, fmt.Errorf("volume %q: %w", v.ID, err)
		}
		if id.String() != v.ID || ids[v.ID] {
			return nil, fmt.Errorf("volume %s is there two times, or its id is not written as list shows it", v.ID)
		}
		ids[v.ID] = true
		if err := node.CheckArgs(v.Args); err != nil {
			return nil, fmt.Errorf("volume %s: %w", v.ID, err)
		}
	}
	return list, nil
}

func strictJSON(b []byte, v any) error {
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		return err
	}
	if _, err := d.Token(); err != io.EOF {
		return errors.New("something follows the end")
	}
	return nil
}

func (p recoverPlan) bytes() ([]byte, error) {
	p.Sum = ""
	b, err := json.Marshal(p)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(b)
	p.Sum = hex.EncodeToString(sum[:])
	b, err = json.MarshalIndent(p, "", " ")
	return append(b, '\n'), err
}

func writePlan(file string, p recoverPlan) error {
	b, err := p.bytes()
	if err != nil {
		return err
	}
	f, err := os.OpenFile(file, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(b)
	return errors.Join(err, f.Sync(), f.Close())
}

func readPlan(file string) (p recoverPlan, err error) {
	b, err := os.ReadFile(file)
	if err != nil {
		return p, err
	}
	err = strictJSON(b, &p)
	if err == nil {
		var same []byte
		if same, err = p.bytes(); err == nil && (p.Format != planFormat || !bytes.Equal(b, same)) {
			err = errors.New("it is not as step 1 wrote it")
		}
	}
	if err != nil {
		return p, fmt.Errorf("--from: %s is no plan that can be used: %w; make a new plan", file, err)
	}
	if !p.Named {
		return p, errors.New("--from: the plan was made without --names-from-take-disk: " + planList)
	}
	return p, nil
}

func recoverPlanCalls(args []string, stdout, stderr io.Writer) int {
	fs := chunkFlagSet("recover-plan", stderr)
	from := fs.String("from", "", "the plan's file")
	off := fs.Bool("checked-off", false, "your word: after the plan was made, the old server was read as switched off, and it stays off")
	err := parseChunkFlags(fs, args)
	if err == nil && !*off {
		err = errors.New("--checked-off is needed: read that the old server is switched off and stays off")
	}
	var p recoverPlan
	if err == nil {
		p, err = readPlan(*from)
	}
	if err != nil {
		return chunkFail(chunkName(fs), stdout, stderr, ops.VolumeStatusExitInvalid, codeBadRequestCLI, err.Error(), false)
	}
	return chunkResult(chunkName(fs), struct {
		Outcome string            `json:"outcome"`
		ReadAt  string            `json:"read_at"`
		Server  string            `json:"server"`
		Before  string            `json:"before"`
		Calls   []json.RawMessage `json:"calls"`
		After   string            `json:"after"`
	}{"CALLS", p.ReadAt, p.Server, planBefore, slices.Concat([]json.RawMessage{}, p.Calls), planAfter}, nil, stdout, stderr)
}
