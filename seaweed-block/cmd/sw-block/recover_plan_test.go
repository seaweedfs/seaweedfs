package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
)

// THE PLAN FOR A LOST SERVER, in two steps.
//
//	sw-block ops chunk recover-plan --holder ID:NUMBER [--holder ...] --to-disk D --target-list FILE --out FILE --volumes FILE [--names-from-take-disk]
//	sw-block ops chunk recover-plan --from FILE --checked-off
//
// A volume that was on the target before has a number there, and a call that
// names another is refused. --target-list is the target's own list: the numbers
// are from it, and there is no plan without it.
//
// Step 1 reads the records and writes the plan; it prints no call. Between the
// steps a person reads that the server is off. Step 2 prints the calls for
// `sw-block host` from the file and asks the store nothing: a volume that its
// old server has opened in between has another generation, and the call with
// the one of the plan is refused.
//
// A call is only for a record that is live and whose holder is one of the given
// whole names. A whole name has a colon: the disk's id and the number that was
// drawn when the disk was taken. A name without one can be on two servers. And
// it needs the arguments of the volume's start, which no record knows: the
// caller's file has them by the volume's id, since a name can be used again.
//
// A program of before takes any name that is typed by hand, also one that looks
// whole. --names-from-take-disk is the caller's word that this store has none;
// without it the plan is a list, and step 2 refuses it.
const (
	lostDisk   = "d1:7f3a91c2e05b4d66"
	livingDisk = "d1:0c55e8a1b2f34d70"
	targetDisk = "d7"
)

type planRow struct {
	Name     string `json:"name"`
	ID       string `json:"id"`
	Gen      uint64 `json:"gen"`
	History  uint64 `json:"history"`
	Holder   string `json:"holder"`
	Position uint64 `json:"position"`
	Size     uint64 `json:"size_bytes"`
	Error    string `json:"error"`
}

type planDoc struct {
	Outcome    string     `json:"outcome"`
	Volumes    []planRow  `json:"volumes"`
	OldName    []planRow  `json:"old_name"`
	NotRead    []planRow  `json:"not_read"`
	NoArgs     []planRow  `json:"no_args"`
	OnTarget   []onTarget `json:"on_target"`
	Server     string     `json:"server"`
	NotThere   []string   `json:"not_there"`
	Next       string     `json:"next"`
	TotalBytes uint64     `json:"total_bytes"`
	Others     []heldBy   `json:"others"`
}

type onTarget struct {
	Name  string `json:"name"`
	ID    string `json:"id"`
	Disk  string `json:"disk"`
	N     uint64 `json:"n"`
	State string `json:"state"`
}

type heldBy struct {
	Holder  string `json:"holder"`
	Volumes int    `json:"volumes"`
}

type planCalls struct {
	Outcome string `json:"outcome"`
	Server  string `json:"server"`
	Before  string `json:"before"`
	After   string `json:"after"`
	Calls   []struct {
		Volume  string   `json:"volume"`
		Seen    *uint64  `json:"seen"`
		Disk    string   `json:"disk"`
		Name    string   `json:"name"`
		Args    []string `json:"args"`
		Restore struct {
			At      uint64  `json:"at"`
			History *uint64 `json:"history"`
			From    string  `json:"from"`
			Fenced  string  `json:"fenced"`
		} `json:"restore"`
	} `json:"calls"`
}

type startArgs struct {
	ID   string   `json:"id"`
	Args []string `json:"args"`
}

type planned struct {
	t     *testing.T
	store *countedStore
	cat   *chunkstore.BCatalog
	dials int
	file  string
	args  []startArgs // --volumes, as the platform has them
	list  string      // --target-list, the answer of the target
}

func newPlanned(t *testing.T) *planned {
	t.Helper()
	p := &planned{t: t, store: &countedStore{memChunkStore: newMemChunkStore()}, file: filepath.Join(t.TempDir(), "plan.json"), list: listOf()}
	prev := dialChunkFiler
	dialChunkFiler = func(string, link.TLSFiles) (chunkstore.Filer, func() error, error) {
		p.dials++
		return p.store, func() error { return nil }, nil
	}
	t.Cleanup(func() { dialChunkFiler = prev })
	var err error
	if p.cat, err = chunkstore.NewBCatalog(p.store, p.store, defaultChunkPathCLI); err != nil {
		t.Fatal(err)
	}
	return p
}

// listOf is a target's answer to GET /list with these volumes, and its disks here.
func listOf(volumes ...string) string {
	return `{"server":"s7","boot":"b","disks":[{"id":"d6","path":"/srv/d6","state":"here"},{"id":"` + targetDisk + `","path":"/srv/d7","state":"here"}],"volumes":[` + strings.Join(volumes, ",") + `]}`
}

func (p *planned) target() string { return p.write("target.json", p.list) }

// volume makes a paused volume, and with a holder one that is live there.
func (p *planned) volume(name, holder string) layout.Head {
	p.t.Helper()
	ctx := context.Background()
	if _, err := p.cat.CreateNamed(ctx, name, layout.Geometry{SizeBytes: 256 << 20, BlockSize: 4096, ChunkBytes: 1 << 20}); err != nil {
		p.t.Fatalf("create %s: %v", name, err)
	}
	p.args = append(p.args, startArgs{p.record(name).VolumeID.String(), []string{"--nvme-subsysnqn", "nqn." + name}})
	if holder == "" {
		return p.record(name)
	}
	return p.claim(name, holder)
}

func (p *planned) claim(name, holder string) layout.Head {
	p.t.Helper()
	ctx := context.Background()
	ref, h, err := p.cat.OpenNamed(ctx, name)
	if err != nil {
		p.t.Fatal(err)
	}
	st, err := p.cat.Store(ref)
	if err != nil {
		p.t.Fatal(err)
	}
	g, _ := h.Birth()
	h, err = layout.StartAt(ctx, st, holder, layout.Endpoint{Data: "127.0.0.1:21000", Control: "127.0.0.1:21001"},
		layout.LocalRoot{Geometry: g, ClaimID: "copy-of-" + name, Fresh: true}, layout.At{VolumeID: ref.ID, Gen: h.Gen})
	if err != nil {
		p.t.Fatalf("%s starts at %s: %v", name, holder, err)
	}
	return h
}

func (p *planned) record(name string) layout.Head {
	p.t.Helper()
	_, h, err := p.cat.OpenNamed(context.Background(), name)
	if err != nil {
		p.t.Fatal(err)
	}
	return h
}

func (p *planned) run(args ...string) (int, string, string) {
	p.t.Helper()
	return runChunkWithin(p.t, 30*time.Second, append([]string{"recover-plan"}, args...)...)
}

// plan is step 1; the exit code is the caller's to judge.
func (p *planned) plan(holders ...string) (int, planDoc) {
	p.t.Helper()
	volumes, _ := json.Marshal(p.args)
	args := []string{"--chunk-filer", "filer:18888", "--to-disk", targetDisk, "--target-list", p.target(), "--out", p.file, "--volumes", p.write("volumes.json", string(volumes)), "--names-from-take-disk"}
	for _, h := range holders {
		args = append(args, "--holder", h)
	}
	_ = os.Remove(p.file)
	code, out, errOut := p.run(args...)
	var d planDoc
	if err := json.Unmarshal([]byte(out), &d); err != nil || d.Outcome != "PLANNED" {
		p.t.Fatalf("step 1: exit %d, %s%s (%v); want the plan", code, out, errOut, err)
	}
	if strings.Contains(out, `"fenced"`) || strings.Contains(out, `"calls"`) {
		p.t.Errorf("step 1 prints a call: %s", out)
	}
	if !strings.Contains(d.Next, "typed by hand") {
		p.t.Errorf("step 1 does not name the limit of the names: %q", d.Next)
	}
	return code, d
}

func (p *planned) write(name, text string) string {
	p.t.Helper()
	file := filepath.Join(filepath.Dir(p.file), name)
	if err := os.WriteFile(file, []byte(text), 0o600); err != nil {
		p.t.Fatal(err)
	}
	return file
}

func (p *planned) calls() planCalls {
	p.t.Helper()
	dials := p.dials
	code, out, errOut := p.run("--from", p.file, "--checked-off")
	var c planCalls
	if err := json.Unmarshal([]byte(out), &c); err != nil || code != 0 || c.Outcome != "CALLS" {
		p.t.Fatalf("step 2: exit %d, %s%s (%v); want the calls", code, out, errOut, err)
	}
	if p.dials != dials {
		p.t.Error("step 2 asks the store: it has to print what was read before the server was seen off")
	}
	return c
}

func names(rows []planRow) (list []string) {
	for _, r := range rows {
		list = append(list, r.Name)
	}
	return list
}

func called(c planCalls) (list []string) {
	for _, l := range c.Calls {
		list = append(list, l.Name)
	}
	return list
}

func (p *planned) requireOnly(want ...string) {
	p.t.Helper()
	if got := called(p.calls()); !slices.Equal(got, want) {
		p.t.Errorf("calls for %v; want %v and no other", got, want)
	}
}

// The plan is the truth of the lost server, all else is counted.
func TestRecoverPlanOfOneServer(t *testing.T) {
	p := newPlanned(t)
	disks := []string{lostDisk, "d2:aaaaaaaaaaaaaaaa", "d3:bbbbbbbbbbbbbbbb"}
	want := map[string]layout.Head{}
	var order []string
	for i := range 100 {
		name := fmt.Sprintf("v%03d", i)
		if h := p.volume(name, disks[i%3]+"/r1"); i%3 == 0 {
			want[name], order = h, append(order, name)
		}
	}
	writes := p.store.writes.Load()
	code, d := p.plan(lostDisk)
	if code != 0 || !slices.Equal(names(d.Volumes), order) || len(d.OldName)+len(d.NotRead)+len(d.NotThere) != 0 {
		t.Fatalf("exit %d, %+v; want the %d volumes of %s in the order of their names", code, d, len(order), lostDisk)
	}
	for _, r := range d.Volumes {
		if h := want[r.Name]; r.ID != h.VolumeID.String() || r.Gen != h.Gen || r.History != h.History() || r.Position != h.Position || r.Holder != h.Holder || r.Size != 256<<20 {
			t.Errorf("%+v; the record is at generation %d, history %d, position %d", r, h.Gen, h.History(), h.Position)
		}
	}
	if d.TotalBytes != uint64(len(order))*256<<20 {
		t.Errorf("%d bytes in all", d.TotalBytes)
	}
	if len(d.Others) != 2 || d.Others[0].Holder != disks[1]+"/r1" || d.Others[0].Volumes != 33 || d.Others[1].Volumes != 33 {
		t.Errorf("others %+v; want 33 volumes at each of the two", d.Others)
	}
	c := p.calls()
	if !slices.Equal(called(c), order) {
		t.Fatalf("calls for %v", called(c))
	}
	for _, l := range c.Calls {
		h, r := want[l.Name], l.Restore
		if l.Volume != h.VolumeID.String() || l.Seen == nil || *l.Seen != 0 || l.Disk != targetDisk || r.At != h.Gen || r.History == nil || *r.History != h.History() || r.From != h.Holder || r.Fenced != "off" ||
			!slices.Equal(l.Args, []string{"--nvme-subsysnqn", "nqn." + l.Name}) {
			t.Errorf("%+v; the record is %s at generation %d, history %d of %s", l, h.VolumeID, h.Gen, h.History(), h.Holder)
		}
	}
	for _, words := range []string{"stays off", "not_at_restore", "another_number", "no cancel", "typed by hand"} {
		if !strings.Contains(c.Before, words) {
			t.Errorf("before the calls it does not say %q: %s", words, c.Before)
		}
	}
	if !strings.Contains(c.After, "list") || !strings.Contains(c.After, "again") {
		t.Errorf("after the calls it does not say how a run that broke off is brought to its end: %s", c.After)
	}
	if n := p.store.writes.Load() - writes; n != 0 {
		t.Errorf("%d writes to the store", n)
	}
}

// A disk with the same id is on a server that lives.
func TestRecoverPlanLeavesTheLivingServerAlone(t *testing.T) {
	p := newPlanned(t)
	p.volume("lost", lostDisk+"/r1")
	p.volume("moved", livingDisk+"/r1")
	if code, d := p.plan(lostDisk); code != 0 || !slices.Equal(names(d.Volumes), []string{"lost"}) {
		t.Errorf("exit %d, %v; want lost alone", code, names(d.Volumes))
	}
	p.requireOnly("lost")
}

// A name without a colon says nothing about which disk it is,
// also when its id is spelled like a whole name.
func TestRecoverPlanHasNoCallForAnOldName(t *testing.T) {
	alias := strings.Replace(lostDisk, ":", ".", 1)
	for _, c := range []struct {
		name, holder, given string
		oldName             bool // else it is among the others, and nothing is left open
		want                []string
	}{
		{"the bare id", "d1/r1", lostDisk, true, []string{"lost"}},
		{"a disk id spelled like the whole name", alias + "/r1", lostDisk, false, []string{"lost"}},
		{"a name of that form typed by hand", "d1:0123456789abcdef/r1", lostDisk, false, []string{"lost"}},
		{"the bare id is given", "d1/r1", "d1", true, nil},
		{"the spelled id is given", alias + "/r1", alias, true, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			p := newPlanned(t)
			p.volume("lost", lostDisk+"/r1")
			p.volume("old", c.holder)
			code, d := p.plan(c.given)
			if !slices.Equal(names(d.Volumes), c.want) {
				t.Errorf("volumes %v; want %v", names(d.Volumes), c.want)
			}
			if slices.Contains(names(d.OldName), "old") != c.oldName || slices.Contains(d.Others, heldBy{c.holder, 1}) == c.oldName || (code != 0) != c.oldName {
				t.Errorf("exit %d, %+v; want the volume at %s as an old name and a failure: %t", code, d, c.holder, c.oldName)
			}
			p.requireOnly(c.want...)
		})
	}
}

// A volume that a program of before serves elsewhere, under a name that
// was typed by hand and is that of the lost disk to the letter. Nothing in the
// record tells it apart, so there is no call unless the caller rules it out.
func TestRecoverPlanIsAListWithoutTheWordAboutNames(t *testing.T) {
	p := newPlanned(t)
	p.volume("by-hand", lostDisk+"/r1")
	volumes, _ := json.Marshal(p.args)
	code, out, errOut := p.run("--chunk-filer", "filer:18888", "--holder", lostDisk, "--to-disk", targetDisk, "--target-list", p.target(), "--out", p.file, "--volumes", p.write("volumes.json", string(volumes)))
	var d planDoc
	if err := json.Unmarshal([]byte(out), &d); err != nil || code != 0 || !slices.Equal(names(d.Volumes), []string{"by-hand"}) || !strings.Contains(d.Next, "--names-from-take-disk") {
		t.Fatalf("exit %d, %s%s; want the list, and the word that is missing", code, out, errOut)
	}
	if code, out, errOut := p.run("--from", p.file, "--checked-off"); code == 0 || strings.Contains(out, `"fenced"`) || !strings.Contains(out+errOut, "--names-from-take-disk") {
		t.Errorf("exit %d, %s%s; want no call, and the word that is missing", code, out, errOut)
	}
	if code, _, _ := p.run("--from", p.file, "--checked-off", "--names-from-take-disk"); code == 0 {
		t.Error("the word is taken after the reading: want it only in step 1")
	}
}

// Nothing to restore, a record that cannot be read, a slip of the hand.
func TestRecoverPlanSaysWhatItLeavesOut(t *testing.T) {
	p := newPlanned(t)
	p.volume("lost", lostDisk+"/r1")
	p.volume("paused", "")
	if code, d := p.plan(lostDisk); code != 0 || !slices.Equal(names(d.Volumes), []string{"lost"}) || len(d.Others) != 0 {
		t.Errorf("beside a paused volume: exit %d, %+v; want lost alone and no holder of the paused one", code, d)
	}
	nobody := "d4:cccccccccccccccc"
	if code, d := p.plan(lostDisk, nobody); code == 0 || !slices.Equal(d.NotThere, []string{nobody}) || len(d.Volumes) != 1 {
		t.Errorf("a name that no record has: exit %d, %+v; want it named and a failure", code, d)
	}
	if err := p.store.CreateEntry(context.Background(), defaultChunkPathCLI+"/"+layout.NamedRecordDir, &filerpb.Entry{Name: "broken", Content: []byte("not a record")}, true); err != nil {
		t.Fatal(err)
	}
	if code, d := p.plan(lostDisk); code == 0 || !slices.Equal(names(d.NotRead), []string{"broken"}) || d.NotRead[0].Error == "" || len(d.Volumes) != 1 {
		t.Errorf("a record that cannot be read: exit %d, %+v; want it named and a failure", code, d)
	}
	p.requireOnly("lost")
}

// The word comes after the reading, and the file is what was read.
func TestRecoverPlanStepsKeepTheirOrder(t *testing.T) {
	p := newPlanned(t)
	p.volume("lost", lostDisk+"/r1")
	p.plan(lostDisk)
	refused := func(name, words string, args ...string) {
		t.Helper()
		if code, out, errOut := p.run(args...); code == 0 || strings.Contains(out, `"fenced"`) || !strings.Contains(out+errOut, words) {
			t.Errorf("%s: exit %d, %s%s; want a refusal that says %q", name, code, out, errOut, words)
		}
	}
	refused("no word", "--checked-off", "--from", p.file)
	volumes := filepath.Join(filepath.Dir(p.file), "volumes.json")
	refused("both steps at once", "--checked-off", "--volumes", volumes, "--chunk-filer", "filer:18888", "--holder", lostDisk, "--to-disk", targetDisk, "--out", p.file+"2", "--checked-off")
	refused("no holder", "--holder", "--volumes", volumes, "--chunk-filer", "filer:18888", "--to-disk", targetDisk, "--target-list", p.target(), "--out", p.file+"3")
	refused("a plan's file with the name from", "--holder is needed", "--volumes", volumes, "--chunk-filer", "filer:18888", "--to-disk", targetDisk, "--target-list", p.target(), "--out", "from")
	refused("no arguments", "--volumes", "--chunk-filer", "filer:18888", "--holder", lostDisk, "--to-disk", targetDisk, "--target-list", p.target(), "--out", p.file+"4")
	refused("no list of the target", "--target-list", "--volumes", volumes, "--chunk-filer", "filer:18888", "--holder", lostDisk, "--to-disk", targetDisk, "--out", p.file+"5")
	refused("a file that is there", "exists", "--volumes", volumes, "--chunk-filer", "filer:18888", "--holder", lostDisk, "--to-disk", targetDisk, "--target-list", p.target(), "--out", p.file)
	b, err := os.ReadFile(p.file)
	if err != nil {
		t.Fatal(err)
	}
	for name, changed := range map[string]string{
		"another disk":  strings.Replace(string(b), targetDisk, "d8", 1),
		"cut off":       string(b[:len(b)/2]),
		"not a plan":    "{}",
		"another space": string(b) + "{}",
	} {
		if changed == string(b) {
			t.Fatalf("%s: the file is not changed", name)
		}
		if err := os.WriteFile(p.file, []byte(changed), 0o600); err != nil {
			t.Fatal(err)
		}
		refused(name, "make a new plan", "--from", p.file, "--checked-off")
	}
}

// The server was back after it was seen off, and opened its volume.
// The call has the generation of the plan, which the record has no more.
func TestRecoverPlanPrintsWhatItHasRead(t *testing.T) {
	p := newPlanned(t)
	then := p.volume("lost", lostDisk+"/r1")
	p.plan(lostDisk)
	ref, h, err := p.cat.OpenNamed(context.Background(), "lost")
	if err != nil {
		t.Fatal(err)
	}
	st, err := p.cat.Store(ref)
	if err != nil {
		t.Fatal(err)
	}
	g, _ := h.Birth()
	now, err := layout.StartAt(context.Background(), st, h.Holder, h.Endpoint(), layout.LocalRoot{Geometry: g, ClaimID: h.ClaimID, Claimed: true, Position: h.Position}, layout.At{VolumeID: ref.ID, Gen: h.Gen})
	if err != nil {
		t.Fatalf("the old server opens its volume: %v", err)
	}
	if now.Gen == then.Gen {
		t.Fatal("the opening did not change the record: the test shows nothing")
	}
	if c := p.calls(); len(c.Calls) != 1 || c.Calls[0].Restore.At != then.Gen {
		t.Errorf("%+v; want generation %d of the plan, not %d of now", c.Calls, then.Gen, now.Gen)
	}
}

// The caller's file has the order and the arguments, by the volume's id. A
// volume that is not in it is listed and gets no call: also when the file has
// the id of an older volume that had the same name.
func TestRecoverPlanTakesOrderAndArguments(t *testing.T) {
	p := newPlanned(t)
	for _, n := range []string{"a", "b", "c"} {
		p.volume(n, lostDisk+"/r1")
	}
	all := p.args
	p.args = []startArgs{all[2], {"000000000000000000000000000000ab", []string{"--nvme-subsysnqn", "nqn.b"}}, all[0]}
	if code, d := p.plan(lostDisk); code == 0 || !slices.Equal(names(d.Volumes), []string{"c", "a"}) || !slices.Equal(names(d.NoArgs), []string{"b"}) {
		t.Errorf("exit %d, %v without arguments %v; want c and a as the file has them, b listed, and a failure", code, names(d.Volumes), names(d.NoArgs))
	}
	p.requireOnly("c", "a")
	if c := p.calls(); len(c.Calls) == 2 && !slices.Equal(c.Calls[0].Args, all[2].Args) {
		t.Errorf("c has the arguments %q", c.Calls[0].Args)
	}
	id := all[0].ID
	for _, bad := range []string{`[{"id":"` + id + `","args":["--nvme-subsysnqn","nqn.a"]},{"id":"` + id + `","args":["--nvme-subsysnqn","nqn.b"]}]`, `{"a":[]}`, `[{"name":"a","args":["--nvme-subsysnqn","nqn.a"]}]`, `[{"id":"` + id + `"}]`} {
		_ = os.Remove(p.file)
		code, out, errOut := p.run("--chunk-filer", "filer:18888", "--holder", lostDisk, "--to-disk", targetDisk, "--target-list", p.target(), "--out", p.file, "--volumes", p.write("bad.json", bad))
		if code == 0 || !strings.Contains(out+errOut, "--volumes") {
			t.Errorf("%s: exit %d, %s%s; want a refusal", bad, code, out, errOut)
		}
	}
}

// A run broke off. The next plan has what is left, and what was restored
// is counted under the disk that has it now.
func TestRecoverPlanAfterARunThatBrokeOff(t *testing.T) {
	p := newPlanned(t)
	h := p.volume("one", lostDisk+"/r1")
	p.volume("two", lostDisk+"/r1")
	p.plan(lostDisk)
	ref, _, err := p.cat.OpenNamed(context.Background(), "one")
	if err != nil {
		t.Fatal(err)
	}
	st, err := p.cat.Store(ref)
	if err != nil {
		t.Fatal(err)
	}
	g, _ := h.Birth()
	target := targetDisk + ":dddddddddddddddd/r1"
	if _, err := layout.RecoverAt(context.Background(), st, target, h.Endpoint(), layout.LocalRoot{Geometry: g, ClaimID: "new", Fresh: true, Position: h.Position},
		layout.Restore{At: layout.At{VolumeID: ref.ID, Gen: h.Gen}, History: h.History(), OldHolder: h.Holder, Fenced: layout.FencedOff}); err != nil {
		t.Fatalf("the first call: %v", err)
	}
	if code, d := p.plan(lostDisk); code != 0 || !slices.Equal(names(d.Volumes), []string{"two"}) || len(d.Others) != 1 || d.Others[0].Holder != target {
		t.Errorf("exit %d, %+v; want two, and one volume at %s", code, d, target)
	}
	p.requireOnly("two")
}

// The target had the volume before. The call names the number of the
// target's list if the volume is gone from the disk of the plan, and there is no
// call for what else the target has of it.
func TestRecoverPlanTakesTheNumberOfTheTarget(t *testing.T) {
	for _, c := range []struct {
		name, disk, want, state string
		n, seen                 uint64
		call                    bool
	}{
		{"it is not there", "", "", "", 0, 0, true},
		{"it is gone from the disk", targetDisk, "gone", "gone", 3, 3, true},
		{"it is gone from another disk", "d6", "gone", "gone", 3, 0, false},
		{"it is stopped there", targetDisk, "stopped", "stopped", 2, 0, false},
		{"it runs there", targetDisk, "run", "down", 5, 0, false},
		{"it lies there without a wish", targetDisk, "", "down", 0, 0, false},
		{"it was not looked at yet", targetDisk, "", "not_known", 0, 0, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			p := newPlanned(t)
			id := p.volume("before", lostDisk+"/r1").VolumeID.String()
			p.volume("other", lostDisk+"/r1")
			others := fmt.Sprintf(`{"id":"000000000000000000000000000000ab","disk":%q,"n":9,"want":"gone","state":"gone","guard":false}`, targetDisk)
			if p.list = listOf(others); c.disk != "" {
				p.list = listOf(others, fmt.Sprintf(`{"id":%q,"disk":%q,"n":%d,"want":%q,"state":%q,"guard":false}`, id, c.disk, c.n, c.want, c.state))
			}
			code, d := p.plan(lostDisk)
			got := p.calls()
			if d.Server != "s7" || got.Server != "s7" {
				t.Errorf("the plan is for server %q, the calls for %q; want s7", d.Server, got.Server)
			}
			if !c.call {
				if want := (onTarget{"before", id, c.disk, c.n, c.state}); code == 0 || !slices.Equal(d.OnTarget, []onTarget{want}) {
					t.Errorf("exit %d, on the target %+v; want a failure and %+v", code, d.OnTarget, want)
				}
				p.requireOnly("other")
				return
			}
			p.requireOnly("before", "other")
			if code != 0 || len(d.OnTarget) != 0 || len(got.Calls) != 2 || *got.Calls[0].Seen != c.seen || *got.Calls[1].Seen != 0 {
				t.Errorf("exit %d, %+v, %+v; want seen %d for the first and 0 for the other", code, d.OnTarget, got.Calls, c.seen)
			}
		})
	}
}

// A disk of the target that was not read can hide a volume.
func TestRecoverPlanNeedsAWholeList(t *testing.T) {
	here := listOf(fmt.Sprintf(`{"id":%q,"disk":%q,"n":3,"want":"gone","state":"gone","guard":false}`, "@ID@", targetDisk)) // known there, and all the same
	for name, c := range map[string]struct{ list, words string }{
		"the target disk is not known": {strings.Replace(here, `"path":"/srv/d7","state":"here"`, `"path":"/srv/d7","state":"not known"`, 1), "d7"},
		"another disk is not known":    {strings.Replace(here, `"path":"/srv/d6","state":"here"`, `"path":"/srv/d6","state":"not known"`, 1), "d6"},
		"another disk is not here":     {strings.Replace(here, `"path":"/srv/d6","state":"here"`, `"path":"/srv/d6","state":"not here"`, 1), "d6"},
		"another server's list":        {strings.ReplaceAll(here, `"`+targetDisk+`"`, `"d8"`), "has no disk"},
		"a refusal":                    {`{"outcome":"refused"}`, "GET /list"},
		"cut off":                      {here[:len(here)-2], "JSON"},
		"nothing":                      {"", "JSON"},
	} {
		if c.list == here {
			t.Fatalf("%s: the list is not changed", name)
		}
		p := newPlanned(t)
		id := p.volume("lost", lostDisk+"/r1").VolumeID.String()
		p.list = strings.ReplaceAll(c.list, "@ID@", id)
		volumes, _ := json.Marshal(p.args)
		code, out, errOut := p.run("--chunk-filer", "filer:18888", "--holder", lostDisk, "--to-disk", targetDisk, "--target-list", p.target(), "--out", p.file,
			"--volumes", p.write("volumes.json", string(volumes)), "--names-from-take-disk")
		if code == 0 || !strings.Contains(out+errOut, "--target-list") || !strings.Contains(out+errOut, c.words) {
			t.Errorf("%s: exit %d, %s%s; want a refusal that says %q", name, code, out, errOut, c.words)
		}
		if _, err := os.Lstat(p.file); err == nil {
			t.Errorf("%s: there is a plan", name)
		}
	}
}
