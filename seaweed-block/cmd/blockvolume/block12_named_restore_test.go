package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
)

// Block 1.2: the operator's RESTORE of a named volume whose holder
// is gone, at the volume's process: the flags (the version shown, the holder
// shown, THE FENCE STATEMENT, checked before anything is dialled or read),
// the read of the record before anything local, and the opening.

func restoreArgs(t *testing.T, extra ...string) []string {
	t.Helper()
	return append([]string{
		"--server-id=m02", "--replica-id=r1", "--data-addr=127.0.0.1:19101", "--ctrl-addr=127.0.0.1:19102",
		"--durable-root=" + t.TempDir(), "--durable-impl=walstore-chunk", "--chunk-filer=filer:18888",
		"--named-volume=n1",
	}, extra...)
}

func TestNamedRestoreFlagsStateTheVersionTheHolderAndTheFence(t *testing.T) {
	id, _ := layout.ParseVolumeID(namedFlagID)
	for _, fenced := range []string{"off", "links"} {
		f, err := parseFlags(restoreArgs(t, "--restore="+namedFlagID+",7,0", "--restore-from=srv-a", "--restore-fenced="+fenced))
		if err != nil {
			t.Fatalf("a restore stated %s: %v", fenced, err)
		}
		want := layout.Restore{At: layout.At{VolumeID: id, Gen: 7}, History: 0, OldHolder: "srv-a", Fenced: fenced}
		if f.namedRestore == nil || *f.namedRestore != want || f.namedOpen != want.At || f.volumeID != "n1" {
			t.Fatalf("parsed restore %+v, version %+v, served volume %q; want %+v", f.namedRestore, f.namedOpen, f.volumeID, want)
		}
	}
	if f, err := parseFlags(restoreArgs(t, "--restore="+namedFlagID+",7,12", "--restore-from=srv-a", "--restore-fenced=off")); err != nil || f.namedRestore == nil || f.namedRestore.History != 12 {
		t.Fatalf("a restore at history 12: %+v, %v", f.namedRestore, err)
	}
	ok := []string{"--restore=" + namedFlagID + ",7,0", "--restore-from=srv-a", "--restore-fenced=off"}
	with := func(i int, v string) []string {
		a := append([]string{}, ok...)
		if v == "" {
			return append(a[:i], a[i+1:]...)
		}
		a[i] = v
		return a
	}
	for name, c := range map[string]struct {
		args []string
		want string
	}{
		"no fence statement":             {with(2, ""), "--restore-fenced"},
		"an empty fence statement":       {with(2, "--restore-fenced="), "--restore-fenced"},
		"another word":                   {with(2, "--restore-fenced=yes"), "--restore-fenced"},
		"the word in upper case":         {with(2, "--restore-fenced=OFF"), "--restore-fenced"},
		"no old holder":                  {with(1, ""), "--restore-from"},
		"with --at too":                  {append(with(0, "--restore="+namedFlagID+",7,0"), "--at="+namedFlagID+",7"), "--at"},
		"no history number":              {with(0, "--restore="+namedFlagID+",7"), "--restore"},
		"a history number not a number":  {with(0, "--restore="+namedFlagID+",7,x"), "--restore"},
		"a history number with a sign":   {with(0, "--restore="+namedFlagID+",7,-1"), "--restore"},
		"a history number, leading zero": {with(0, "--restore="+namedFlagID+",7,01"), "--restore"},
		"generation 0":                   {with(0, "--restore="+namedFlagID+",0,0"), "--restore"},
		"a fourth part":                  {with(0, "--restore="+namedFlagID+",7,0,1"), "--restore"},
		"the fence statement alone":      {[]string{"--at=" + namedFlagID + ",7", "--restore-fenced=off"}, "--restore-fenced"},
		"the old holder alone":           {[]string{"--at=" + namedFlagID + ",7", "--restore-from=srv-a"}, "--restore-from"},
	} {
		f, err := parseFlags(restoreArgs(t, c.args...))
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v (restore %+v); want a refusal naming %s", name, err, f.namedRestore, c.want)
		}
	}
	// The refusal for a missing statement says what the statement states.
	_, err := parseFlags(restoreArgs(t, with(2, "")...))
	if err == nil || !strings.Contains(err.Error(), "off") || !strings.Contains(err.Error(), "links") || !strings.Contains(err.Error(), "nothing was read") {
		t.Errorf("no fence statement: %v; want the two statements named and 'nothing was read'", err)
	}
	// A restore means nothing without a named volume.
	plain := append(phase150RequiredBlockvolumeArgs(), ok...)
	if _, err := parseFlags(plain); err == nil || !strings.Contains(err.Error(), "--restore") {
		t.Errorf("--restore without --named-volume: %v; want a refusal", err)
	}
}

// THE RECORD IS READ BEFORE ANYTHING LOCAL, for a restore too: the process
// goes on to the opening only for a Live record that is exactly what the
// restore names (id, generation, history, holder), or when a copy is already
// here (a rerun: the opening judges, on the copy's own id). Every other
// answer is final with nothing created.
func TestOpenNamedVolumeForARestore(t *testing.T) {
	fixture := func(t *testing.T) (context.Context, flags, layout.Head, func(flags) (namedOpen, error), func(*flags) *workspaceExit) {
		ctx, cat, res, f := namedOpenFixture(t)
		s, err := cat.Store(res.Ref)
		if err != nil {
			t.Fatal(err)
		}
		h, err := layout.StartAt(ctx, s, "srv-a", layout.Endpoint{}, layout.LocalRoot{Geometry: namedOpenTestGeo, ClaimID: "k-a", Fresh: true}, f.namedOpen)
		if err != nil {
			t.Fatal(err)
		}
		f.namedRestore = &layout.Restore{At: layout.At{VolumeID: h.VolumeID, Gen: h.Gen}, History: h.History(), OldHolder: "srv-a", Fenced: layout.FencedOff}
		f.namedOpen = f.namedRestore.At
		open := func(f flags) (namedOpen, error) { return openNamedVolume(ctx, cat, f) }
		start := func(f *flags) *workspaceExit {
			_, out := startNamedVolume(ctx, f, func(chunkFlags) (chunkWiring, error) {
				return chunkWiring{bCatalog: cat, close: func() error { return nil }}, nil
			})
			return out
		}
		return ctx, f, h, open, start
	}

	t.Run("a Live record exactly as shown, no local copy: it goes on, nothing created", func(t *testing.T) {
		_, f, h, open, _ := fixture(t)
		o, err := open(f)
		if err != nil {
			t.Fatalf("the read for a restore of the record as shown: %v", err)
		}
		if want := filepath.Join(f.durableRoot, h.VolumeID.String()); o.root != want {
			t.Fatalf("the local directory is %q; want %q", o.root, want)
		}
		rootIsEmpty(t, f.durableRoot)
	})

	for name, change := range map[string]func(*layout.Restore){
		"another generation": func(r *layout.Restore) { r.At.Gen++ },
		"another history":    func(r *layout.Restore) { r.History++ },
		"another holder":     func(r *layout.Restore) { r.OldHolder = "srv-b" },
	} {
		t.Run("the record is not what the restore names ("+name+"), no local copy: final, nothing created", func(t *testing.T) {
			_, f, h, open, start := fixture(t)
			r := *f.namedRestore
			change(&r)
			f.namedRestore, f.namedOpen = &r, r.At
			base := f.durableRoot
			_, err := open(f)
			if !errors.Is(err, layout.ErrNotAtVersion) {
				t.Fatalf("%v; want layout.ErrNotAtVersion", err)
			}
			for _, shown := range []string{fmt.Sprintf("generation %d", h.Gen), fmt.Sprintf("history %d", h.History()), `"srv-a"`, "named-restore-show"} {
				if !strings.Contains(err.Error(), shown) {
					t.Fatalf("the refusal does not show %q: %v", shown, err)
				}
			}
			if out := start(&f); out == nil || out.code != exitWorkspaceSuperseded || out.reason != "named_open_refused" {
				t.Fatalf("exit %+v; want %d named_open_refused", out, exitWorkspaceSuperseded)
			}
			rootIsEmpty(t, base)
		})
	}

	t.Run("a Detached record: final, and it names the start by name", func(t *testing.T) {
		ctx, cat, res, f := namedOpenFixture(t)
		f.namedRestore = &layout.Restore{At: layout.At{VolumeID: res.Ref.ID, Gen: res.Gen}, OldHolder: "srv-a", Fenced: layout.FencedOff}
		_, err := openNamedVolume(ctx, cat, f)
		if !errors.Is(err, layout.ErrNotAtVersion) || !strings.Contains(err.Error(), "--at") {
			t.Fatalf("a restore of a Detached record: %v; want final, naming the start by name with --at", err)
		}
		rootIsEmpty(t, f.durableRoot)
	})

	t.Run("a rerun: a copy is here, the record moved on: the opening judges", func(t *testing.T) {
		_, f, h, open, _ := fixture(t)
		if err := os.MkdirAll(filepath.Join(f.durableRoot, h.VolumeID.String()), 0o700); err != nil {
			t.Fatal(err)
		}
		r := *f.namedRestore
		r.At.Gen-- // the record is past what the restore names: as after the restore landed
		f.namedRestore, f.namedOpen = &r, r.At
		if _, err := open(f); err != nil {
			t.Fatalf("a rerun with a copy here: %v; want it to go on to the opening", err)
		}
	})

	t.Run("the local copy cannot be examined: not final, no advice", func(t *testing.T) {
		_, f, _, open, start := fixture(t)
		r := *f.namedRestore
		r.At.Gen--
		f.namedRestore, f.namedOpen = &r, r.At
		was := statNamedCopy
		statNamedCopy = func(string) (os.FileInfo, error) { return nil, errors.New("input/output error") }
		defer func() { statNamedCopy = was }()
		if _, err := open(f); !errors.Is(err, errNamedCopyUnknown) || errors.Is(err, layout.ErrNotAtVersion) {
			t.Fatalf("%v; want errNamedCopyUnknown, not a final refusal", err)
		}
		if out := start(&f); out == nil || out.code != exitWorkspaceRetry || out.reason != "named_local_copy_unknown" {
			t.Fatalf("exit %+v; want %d named_local_copy_unknown", out, exitWorkspaceRetry)
		}
	})
}

// RecoverAt on the fake of the existing opening tests: it runs no restore.
func (o *fakeNamedOpener) RecoverAt(context.Context, string, layout.Restore) error {
	o.opens++
	return errors.New("test: this fake runs no restore")
}

type fakeNamedRestorer struct {
	fakeNamedOpener
	restores int
	restore  layout.Restore
	err      error
}

func (o *fakeNamedRestorer) RecoverAt(_ context.Context, v string, r layout.Restore) error {
	o.restores++
	o.volume, o.restore = v, r
	return o.err
}

// THE OPENING OF A RESTORE: the provider's RecoverAt, once, with the restore
// as typed, and never OpenAt; its exits are the opening's (78 refused for
// good, 75 stopped); the restore's arguments are added where the exit record
// is built (TestARestoresExitsCarryItsArguments). A stopped restore says to
// start it again ON THE SAME ROOT.
func TestOpenNamedDurableRunsTheRestore(t *testing.T) {
	id, _ := layout.ParseVolumeID(namedFlagID)
	r := layout.Restore{At: layout.At{VolumeID: id, Gen: 7}, History: 2, OldHolder: "srv-a", Fenced: layout.FencedLinks}
	f := flags{namedVolume: "n1", volumeID: "n1", namedOpen: r.At, namedRestore: &r}
	ok := &fakeNamedRestorer{}
	if out := openNamedDurable(context.Background(), ok, f); out != nil {
		t.Fatalf("an accepted restore: exit %+v; want none", out)
	}
	if ok.restores != 1 || ok.opens != 0 || ok.volume != "n1" || ok.restore != r {
		t.Fatalf("RecoverAt asked %d times, OpenAt %d times, for %q with %+v; want once, never, n1, the restore as typed", ok.restores, ok.opens, ok.volume, ok.restore)
	}
	for name, c := range map[string]struct {
		err    error
		code   int
		reason string
		says   string
	}{
		"refused for good":          {fmt.Errorf("%w: moved", durable.ErrNamedOpeningRefused), exitWorkspaceSuperseded, "opening_refused", "the restore of named volume"},
		"the write refused or lost": {fmt.Errorf("%w: no answer", durable.ErrOpeningStopped), exitWorkspaceRetry, "opening_stopped", "ON THE SAME --durable-root"},
		"the store does not sync":   {&chunkstore.CatalogError{Code: "store_not_synced", Message: "this try sent nothing"}, exitWorkspaceSuperseded, "store_not_synced", "this try"},
		"the store did not say so":  {&chunkstore.CatalogError{Code: "store_sync_unknown", Message: "this try sent nothing"}, exitWorkspaceRetry, "store_sync_unknown", "this try"},
		"another failure":           {errors.New("seed failed"), 1, "named_open_failed", "the restore of named volume"},
	} {
		out := openNamedDurable(context.Background(), &fakeNamedRestorer{err: c.err}, f)
		if out == nil || out.code != c.code || out.reason != c.reason || !strings.Contains(out.detail, c.says) {
			t.Errorf("%s: exit %+v; want %d %s saying %q", name, out, c.code, c.reason, c.says)
		}
	}
	// A start by name is as it was: OpenAt, never RecoverAt.
	plain := &fakeNamedRestorer{}
	g := f
	g.namedRestore = nil
	if out := openNamedDurable(context.Background(), plain, g); out != nil || plain.opens != 1 || plain.restores != 0 {
		t.Fatalf("a start by name: exit %+v, OpenAt %d, RecoverAt %d; want none, once, never", out, plain.opens, plain.restores)
	}
}

// THE START LINE OF A RESTORE.
// It prints the restore's arguments, the fence statement among
// them; what the record shows NOW (id, generation, history, holder, its
// CURRENT position); the stamp of the current root, labelled as its WRITER's
// clock (the holder that uploaded it stamps the entry before its commit: it
// is not the store's clock); and the cold-boot sentence. WHAT WAS GIVEN UP IS
// NOT TIED TO THE CURRENT POSITION: a unit keeps its restore arguments, and at
// a later restart the record's position has moved on (restored at 10, cut to
// 20: writes 11 to 20 of the old holder were given up too, and a line saying
// "after position 20" would hide them). The line says the loss is everything
// the old holder acknowledged after the position the record held WHEN THE
// RESTORE LANDED, and that this read cannot show that position.
func TestNamedRestoreStartLine(t *testing.T) {
	ctx, cat, res, f := namedOpenFixture(t)
	s, err := cat.Store(res.Ref)
	if err != nil {
		t.Fatal(err)
	}
	held, err := layout.StartAt(ctx, s, "srv-a", layout.Endpoint{}, layout.LocalRoot{Geometry: namedOpenTestGeo, ClaimID: "k-a", Fresh: true}, f.namedOpen)
	if err != nil {
		t.Fatal(err)
	}
	r := layout.Restore{At: layout.At{VolumeID: held.VolumeID, Gen: held.Gen}, History: held.History(), OldHolder: "srv-a", Fenced: layout.FencedLinks}
	now, err := layout.RecoverAt(ctx, s, "srv-t", layout.Endpoint{}, layout.LocalRoot{Geometry: namedOpenTestGeo, ClaimID: "k-t", Fresh: true, Position: held.Position}, r)
	if err != nil {
		t.Fatal(err)
	}
	show := chunkstore.NamedRestoreShow{Ref: res.Ref, Head: now, RootStampNS: 1797836400 * 1e9}
	says := func(what, line string, wants ...string) {
		t.Helper()
		for _, want := range wants {
			if !strings.Contains(line, want) {
				t.Errorf("%s: the start line does not say %q:\n%s", what, want, line)
			}
		}
	}
	neverSays := func(what, line string, wrongs ...string) {
		t.Helper()
		for _, wrong := range wrongs {
			if strings.Contains(line, wrong) {
				t.Errorf("%s: the start line says %q:\n%s", what, wrong, line)
			}
		}
	}
	line := namedRestoreStartLine("n1", r, show, nil)
	says("at the restore", line, r.Args(), "--restore-fenced links",
		fmt.Sprintf("id %s", now.VolumeID), fmt.Sprintf("generation %d", now.Gen), fmt.Sprintf("history %d", held.History()+1),
		fmt.Sprintf("its position is now %d", now.Position),
		"stamped 2026-12-21T07:00:00Z by its writer's clock",
		"ALL acknowledged writes of srv-a after the position the record held when the restore landed",
		"after a restore the guest must COLD BOOT: no memory image of it is valid")
	neverSays("at the restore", line, "store's clock", "after that position", fmt.Sprintf("after position %d", now.Position))

	// A LATER RESTART on the same root: the restored holder has cut since.
	later := show
	later.Head.Gen += 2
	later.Head.Position += 20
	line = namedRestoreStartLine("n1", r, later, nil)
	says("at a later restart", line, r.Args(), fmt.Sprintf("its position is now %d", later.Head.Position),
		"after the position the record held when the restore landed", "this read cannot show that position")
	neverSays("at a later restart", line, "after that position", fmt.Sprintf("after position %d", later.Head.Position), fmt.Sprintf("protected at position %d", later.Head.Position))

	show.RootStampNS = 0
	says("no stamp", namedRestoreStartLine("n1", r, show, nil), "not known")
	says("the record unread", namedRestoreStartLine("n1", r, chunkstore.NamedRestoreShow{}, errors.New("connection reset")),
		r.Args(), "connection reset", "after the position the record held when the restore landed",
		"after a restore the guest must COLD BOOT: no memory image of it is valid")
}

// EVERY EXIT OF A PROCESS STARTED UNDER A RESTORE CARRIES THE RESTORE's
// ARGUMENTS, the fence statement among them (the statement
// is stored nowhere else, so the last-exit record is where "who stated what"
// is found). They are rendered ONCE, where the exit record and the final line
// are built, for every exit: a start that could not dial the store, a refused
// or stopped restore, and every exit of a process that restored and ran, its
// normal stop among them. A start by name gets nothing added.
func TestARestoresExitsCarryItsArguments(t *testing.T) {
	id, _ := layout.ParseVolumeID(namedFlagID)
	r := layout.Restore{At: layout.At{VolumeID: id, Gen: 7}, History: 2, OldHolder: "srv-a", Fenced: layout.FencedLinks}
	f := flags{namedVolume: "n1", volumeID: "n1", replicaID: "r1", serverID: "s2", durableRoot: t.TempDir(), namedOpen: r.At, namedRestore: &r}
	recorded := func(f flags, out workspaceExit) (holderExitRecord, string) {
		t.Helper()
		var data []byte
		var stderr bytes.Buffer
		<-beginExitDiagnosticsUsing(f, out, &stderr, func(_ string, d []byte, _ time.Time) error {
			data = append([]byte(nil), d...)
			return nil
		})
		var rec holderExitRecord
		if err := json.Unmarshal(data, &rec); err != nil {
			t.Fatalf("the exit record %q: %v", data, err)
		}
		return rec, stderr.String()
	}
	once := func(what string, f flags, out workspaceExit) {
		t.Helper()
		rec, line := recorded(f, out)
		if n := strings.Count(rec.Detail, r.Args()); n != 1 {
			t.Errorf("%s: the exit record's detail carries the restore's arguments %d times; want once: %q", what, n, rec.Detail)
		}
		if !strings.Contains(line, "--restore-fenced links") {
			t.Errorf("%s: the final line does not carry the fence statement: %s", what, line)
		}
	}

	// The store cannot be dialled: nothing was read, and still the record says who stated what.
	g := f
	_, out := startNamedVolume(context.Background(), &g, func(chunkFlags) (chunkWiring, error) {
		return chunkWiring{}, errors.New("connection refused")
	})
	if out == nil || out.reason != "named_store_unavailable" {
		t.Fatalf("setup: the failed dial's exit: %+v", out)
	}
	once("the store cannot be dialled", g, *out)

	// A refused and a stopped restore.
	for name, err := range map[string]error{
		"refused for good":          fmt.Errorf("%w: moved", durable.ErrNamedOpeningRefused),
		"the write refused or lost": fmt.Errorf("%w: no answer", durable.ErrOpeningStopped),
		"another failure":           errors.New("seed failed"),
	} {
		once(name, f, *openNamedDurable(context.Background(), &fakeNamedRestorer{err: err}, f))
	}

	// It restored and ran: every registered exit, the normal stop among them, with or without a detail.
	for reason, code := range holderExitReasons {
		once("exit "+reason, f, workspaceExit{code: code, reason: reason, detail: "what to do"})
		once("exit "+reason+" with no detail", f, workspaceExit{code: code, reason: reason})
	}

	// A start by name: nothing is added.
	plain := f
	plain.namedRestore = nil
	if rec, _ := recorded(plain, workspaceExit{code: 75, reason: "opening_stopped", detail: "what to do"}); rec.Detail != "what to do" {
		t.Errorf("a start by name: the exit record's detail is %q; want it as given", rec.Detail)
	}
}
