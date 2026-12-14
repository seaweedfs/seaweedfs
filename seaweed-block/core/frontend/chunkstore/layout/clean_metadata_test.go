package layout

import (
	"context"
	"errors"
	"path"
	"testing"
)

func metadataFixture(t *testing.T) (*memObjects, *Head, *Reader, RootName, []string) {
	t.Helper()
	o, h, _, _ := removeFixture(t)
	root, segs, err := Build(manifest(ref("v1", 5, "e")))
	if err != nil {
		t.Fatal(err)
	}
	rn, raw, err := NameRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	o.put(rn.Path(), raw, "s0")
	names := []string{rn.Path()}
	for sn, b := range segs {
		o.put(sn.Path(), b, "s0")
		names = append(names, sn.Path())
	}
	r, err := NewReader(removeBase, "v1", o.fetch)
	if err != nil {
		t.Fatal(err)
	}
	return o, h, r, rn, names
}

func TestCleanerMetadataRetainsCurrentSnapshotAndDependent(t *testing.T) {
	ctx := context.Background()
	o, h, r, _, dead := metadataFixture(t)
	h.State = StateLive
	snap := h.Snapshots["daily"]
	snap.Dependents = deps(snap.Root, "target")
	h.Snapshots["daily"] = snap
	for name, f := range map[string]func() (Head, bool, error){
		"operator":  func() (Head, bool, error) { return h.DeleteSnapshot("daily") },
		"retention": func() (Head, bool, error) { return h.RetireSnapshot("daily", 100) },
	} {
		if _, _, err := f(); !errors.Is(err, ErrHasDependents) {
			t.Fatalf("%s removed dependent snapshot: %v", name, err)
		}
	}
	cleaner := NewCleaner(&memHead{h: h}, r, o, me, "c1")
	for _, kind := range []string{RootDir, SegDir} {
		var names []string
		for p := range o.objs {
			if path.Dir(p) == path.Join(volRoot, kind) {
				names = append(names, path.Base(p))
			}
		}
		if _, err := cleaner.Page(ctx, kind, 0, names); err != nil {
			t.Fatal(err)
		}
	}
	for _, rel := range dead {
		if o.has(rel) {
			t.Fatalf("unnamed metadata retained: %s", rel)
		}
	}
	for _, rn := range HeadRoots(*h) {
		if !o.has(rn.Path()) {
			t.Fatalf("HEAD root removed: %s", rn)
		}
	}
	if err := reachableMissing(h, o.data()); err != nil {
		t.Fatal(err)
	}
}

func TestCleanerMetadataRefusesOutsideOwnCleaning(t *testing.T) {
	for name, edit := range map[string]func(*Head){
		"idle":        func(h *Head) { h.Activity = Activity{Kind: ActIdle} },
		"snapshot":    func(h *Head) { h.Activity = Activity{Kind: ActSnap, Session: "s"} },
		"foreign":     func(h *Head) { h.Epoch++ },
		"other clean": func(h *Head) { h.Activity.Session = "other" },
	} {
		t.Run(name, func(t *testing.T) {
			o, h, r, rn, _ := metadataFixture(t)
			edit(h)
			if _, err := NewCleaner(&memHead{h: h}, r, o, me, "c1").Page(context.Background(), RootDir, 0, []string{rn.String()}); err == nil || len(o.writes) != 0 {
				t.Fatalf("err=%v writes=%v", err, o.writes)
			}
		})
	}
}

func TestCleanerMetadataReuseDefeatsLateMarkAndDelete(t *testing.T) {
	for _, kind := range []string{RootDir, SegDir} {
		for _, when := range []string{"plan", "mark", "delete"} {
			t.Run(kind+"/"+when, func(t *testing.T) {
				o, h, r, _, dead := metadataFixture(t)
				rel := dead[0]
				if kind == SegDir {
					rel = dead[1]
				}
				reuse := func() {
					raw := append([]byte(nil), o.objs[o.full(rel)].data...)
					if err := EnsureObject(context.Background(), o, rel, raw, "successor"); err != nil {
						t.Fatal(err)
					}
				}
				if when == "plan" {
					o.afterStat = func(got string) {
						if got == rel {
							o.afterStat = nil
							reuse()
						}
					}
				} else {
					o.hook = func(op, got string) {
						if op == when && got == rel {
							o.hook = nil
							reuse()
						}
					}
				}
				if _, err := NewCleaner(&memHead{h: h}, r, o, me, "c1").Page(context.Background(), kind, 0, []string{path.Base(rel)}); err != nil {
					t.Fatal(err)
				}
				if !o.has(rel) || o.objs[o.full(rel)].meta.Session != "successor" {
					t.Fatal("late removal erased a reused object")
				}
			})
		}
	}
}

func TestCleanerRecreatesRemovedRootBeforeRenamingIt(t *testing.T) {
	ctx := context.Background()
	o, h, r, rn, dead := metadataFixture(t)
	cleaner := NewCleaner(&memHead{h: h}, r, o, me, "c1")
	for _, rel := range dead {
		if _, err := cleaner.Page(ctx, path.Dir(rel), 0, []string{path.Base(rel)}); err != nil {
			t.Fatal(err)
		}
	}
	if o.has(rn.Path()) {
		t.Fatal("root was not removed")
	}
	next := manifest(ref("v1", 5, "e"))
	root, segs, err := Build(next)
	if err != nil {
		t.Fatal(err)
	}
	if err := EnsureObject(ctx, o, next[5].Chunk.Path(), []byte("e"), "again"); err != nil {
		t.Fatal(err)
	}
	got, err := PrepareRoot(ctx, o, root, segs, "again")
	if err != nil || got != rn {
		t.Fatalf("recreate: %v", err)
	}
	prev := manifest(ref("v1", 0, "a"), ref("v1", 3, "b"))
	h.Activity = Activity{Kind: ActSnap, Session: "again"}
	st := &memHead{h: h}
	published, err := RunCommit(ctx, st, o, "v1", me, CommitRequest{Session: "again", Prev: prev, Next: next, Position: 1, State: StateLive}, CauseCommit)
	if err != nil {
		t.Fatal(err)
	}
	if err := reachableMissing(&published, o.data()); err != nil {
		t.Fatal(err)
	}
}
