package layout

import (
	"context"
	"errors"
	"sort"
	"testing"
)

func deleteIntentFixture(t *testing.T) (*chainStore, ListCursor, ListPage) {
	t.Helper()
	s, _, _ := chainFixture(t)
	s.h.Activity = Activity{Kind: ActIdle}
	s.h.Current = nil
	raw := []byte("old payload")
	n := NameChunk(1, raw)
	root, segs, err := Build(map[uint64]Ref{1: {Owner: "v1", OwnerID: s.volume, Chunk: n}})
	if err != nil {
		t.Fatal(err)
	}
	rn, rb, err := NameRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	s.put(n.Path(), raw, "old")
	entries := []string{n.Path(), rn.Path()}
	for sn, data := range segs {
		s.put(sn.Path(), data, "old")
		entries = append(entries, sn.Path())
	}
	s.put(rn.Path(), rb, "old")
	s.h.Snapshots = map[string]Snapshot{"daily": {Root: rn, Gen: 4}}
	sort.Strings(entries)
	p := ListPage{VolumeID: s.volume, Kind: ListSnapshotDeleteIntent, Producer: "delete-1", Generation: s.h.Gen + 1, Pages: 1, Target: &SnapshotTarget{Name: "daily", Gen: 4}, Entries: entries}
	ref, err := p.Ref()
	if err != nil {
		t.Fatal(err)
	}
	c := ListCursor{Ref: ref, Kind: p.Kind, Producer: p.Producer, Generation: p.Generation, Target: p.Target}
	return s, c, p
}

func TestDeleteSnapshotWithIntent_Closure(t *testing.T) {
	s, c, p := deleteIntentFixture(t)
	ctx := context.Background()
	base := s.h.Gen
	if _, err := RunDeleteSnapshotWithIntent(ctx, s, base, c); !errors.Is(err, ErrListPageMissing) || s.updates != 0 {
		t.Fatalf("unname without durable intent: %v", err)
	}
	if _, err := StageSnapshotDeletePage(ctx, s, base, p); err != nil {
		t.Fatal(err)
	}
	h, err := RunDeleteSnapshotWithIntent(ctx, s, base, c)
	if err != nil || h.Snapshots["daily"].Gen != 0 || !sameList(h.List, &c) || s.updates != 1 {
		t.Fatalf("not one unlink+intent CAS: %+v writes%d %v", h, s.updates, err)
	}
	if _, err := RunDeleteSnapshotWithIntent(ctx, s, base, c); err != nil || s.updates != 1 {
		t.Fatalf("replay: %v", err)
	}
}

func deleteIntentReader(t *testing.T, s *chainStore) *Reader {
	t.Helper()
	v := Volume{ID: s.volume, Name: "v1", Geometry: tableGeometry, Format: VolumeFormat}
	raw, err := v.Encode()
	if err != nil {
		t.Fatal(err)
	}
	s.put(VolumeName, raw, "volume")
	r, err := NewReader("/swblock/chunks", "v1", s.fetch)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestConsumeSnapshotDeleteIntent_Closure(t *testing.T) {
	s, c, p := deleteIntentFixture(t)
	ctx := context.Background()
	r := deleteIntentReader(t, s)
	base := s.h.Gen
	if _, err := StageSnapshotDeletePage(ctx, s, base, p); err != nil {
		t.Fatal(err)
	}
	if _, err := RunDeleteSnapshotWithIntent(ctx, s, base, c); err != nil {
		t.Fatal(err)
	}
	// Only durable HEAD/pages and the store remain. No receipt, owner token,
	// holder identity, original CLI or process memory is supplied to resume.
	h, err := RunConsumeSnapshotDeleteIntent(ctx, s, r)
	if err != nil || h.List != nil {
		t.Fatalf("resume: %+v %v", h.List, err)
	}
	for _, rel := range p.Entries {
		if _, found, _ := s.Stat(ctx, rel); found {
			t.Fatalf("unfinished physical work %s", rel)
		}
	}
	if _, found, _ := s.ReadListPage(ctx, c.Ref); !found {
		t.Fatal("consumer retired its own page before cursor settlement")
	}
}

func TestRunDeleteSnapshotWithIntent_InterruptAtEveryStep(t *testing.T) {
	for _, after := range []bool{false, true} {
		t.Run(map[bool]string{false: "before", true: "lost-reply"}[after], func(t *testing.T) {
			s, c, p := deleteIntentFixture(t)
			ctx := context.Background()
			base := s.h.Gen
			if _, err := StageSnapshotDeletePage(ctx, s, base, p); err != nil {
				t.Fatal(err)
			}
			s.memHead.killAt, s.memHead.after = 1, after
			if _, err := RunDeleteSnapshotWithIntent(ctx, s, base, c); !errors.Is(err, errKilled) {
				t.Fatal(err)
			}
			_, row := s.h.Snapshots["daily"]
			if row == after || (s.h.List != nil) != after {
				t.Fatalf("torn row/intent: row%v intent%v", row, s.h.List != nil)
			}
			s.memHead.dead, s.memHead.killAt = false, 0
			if _, err := RunDeleteSnapshotWithIntent(ctx, s, base, c); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestRunConsumeSnapshotDeleteIntent_InterruptAtEveryStep(t *testing.T) {
	for _, after := range []bool{false, true} {
		t.Run(map[bool]string{false: "before", true: "lost-reply"}[after], func(t *testing.T) {
			s, c, p := deleteIntentFixture(t)
			ctx := context.Background()
			r := deleteIntentReader(t, s)
			base := s.h.Gen
			if _, err := StageSnapshotDeletePage(ctx, s, base, p); err != nil {
				t.Fatal(err)
			}
			if _, err := RunDeleteSnapshotWithIntent(ctx, s, base, c); err != nil {
				t.Fatal(err)
			}
			s.memHead.killAt, s.memHead.after = s.updates+1, after
			if _, err := RunConsumeSnapshotDeleteIntent(ctx, s, r); !errors.Is(err, errKilled) {
				t.Fatal(err)
			}
			if _, found, _ := s.ReadListPage(ctx, c.Ref); !found {
				t.Fatal("intent page retired on unknown cursor")
			}
			s.memHead.dead, s.memHead.killAt = false, 0
			if h, err := RunConsumeSnapshotDeleteIntent(ctx, s, r); err != nil || h.List != nil {
				t.Fatalf("resume: %+v %v", h.List, err)
			}
		})
	}
}

func TestDeleteIntentOfflineAndReplacementPreserved(t *testing.T) {
	for _, detached := range []bool{false, true} {
		t.Run(map[bool]string{false: "same-name-replacement", true: "detached-no-holder-claim"}[detached], func(t *testing.T) {
			s, c, p := deleteIntentFixture(t)
			ctx := context.Background()
			r := deleteIntentReader(t, s)
			oldRoot := s.h.Snapshots["daily"].Root
			if detached {
				empty, _, _ := Build(nil)
				rn, raw, _ := NameRoot(empty)
				s.put(rn.Path(), raw, "current")
				s.h.Current, s.h.State = &rn, StateDetached
			}
			base := s.h.Gen
			if _, err := StageSnapshotDeletePage(ctx, s, base, p); err != nil {
				t.Fatal(err)
			}
			if _, err := RunDeleteSnapshotWithIntent(ctx, s, base, c); err != nil {
				t.Fatal(err)
			}
			if !detached {
				next := s.h.clone()
				next.Snapshots["daily"] = Snapshot{Root: oldRoot, Gen: next.Gen + 1}
				if err := s.UpdateHead(ctx, s.h.Gen, next, CauseSnapshotUnchanged); err != nil {
					t.Fatal(err)
				}
				if _, err := RunDeleteSnapshotWithIntent(ctx, s, base, c); err != nil {
					t.Fatal(err)
				}
			}
			h, err := RunConsumeSnapshotDeleteIntent(ctx, s, r)
			if err != nil || h.List != nil {
				t.Fatalf("consume: %v", err)
			}
			if detached {
				if h.State != StateDetached || h.Epoch != me.Epoch || h.Holder != me.Holder {
					t.Fatal("intent claimed ownership")
				}
			} else {
				if h.Snapshots["daily"].Gen != base+2 {
					t.Fatal("replacement incarnation changed")
				}
				for _, rel := range p.Entries {
					if _, found, _ := s.Stat(ctx, rel); !found {
						t.Fatalf("replacement lost %s", rel)
					}
				}
			}
		})
	}
}

type intentMarkConflict struct {
	*chainStore
	conflicted bool
}

func (s *intentMarkConflict) Mark(ctx context.Context, rel string, expect ObjectMeta, mark string) error {
	if !s.conflicted {
		s.conflicted = true
		if err := s.chainStore.Mark(ctx, rel, expect, "other-executor"); err != nil {
			return err
		}
		return ErrPrecondition
	}
	return s.chainStore.Mark(ctx, rel, expect, mark)
}

func TestDeleteIntentMarkConflictKeepsUnfinishedPage(t *testing.T) {
	s, c, p := deleteIntentFixture(t)
	ctx := context.Background()
	r := deleteIntentReader(t, s)
	base := s.h.Gen
	if _, err := StageSnapshotDeletePage(ctx, s, base, p); err != nil {
		t.Fatal(err)
	}
	if _, err := RunDeleteSnapshotWithIntent(ctx, s, base, c); err != nil {
		t.Fatal(err)
	}
	contended := &intentMarkConflict{chainStore: s}
	if _, err := RunConsumeSnapshotDeleteIntent(ctx, contended, r); !errors.Is(err, ErrPrecondition) || !sameList(s.h.List, &c) {
		t.Fatalf("unfinished mark advanced: %v", err)
	}
	if h, err := RunConsumeSnapshotDeleteIntent(ctx, contended, r); err != nil || h.List != nil {
		t.Fatalf("retry: %v", err)
	}
}

func TestDeleteIntentMissingPageAndRootRefuseBeforeUnlinkOrEffects(t *testing.T) {
	s, c, p := deleteIntentFixture(t)
	ctx := context.Background()
	r := deleteIntentReader(t, s)
	base := s.h.Gen
	p.Entries = p.Entries[:1] // a chunk, deliberately omit the captured root
	ref, err := StageSnapshotDeletePage(ctx, s, base, p)
	if err != nil {
		t.Fatal(err)
	}
	bad := *c.clone()
	bad.Ref = ref
	if _, err := RunDeleteSnapshotWithIntent(ctx, s, base, bad); !errors.Is(err, ErrMalformed) || s.updates != 0 {
		t.Fatalf("incomplete identity unlinked: %v", err)
	}
	_, c, p = deleteIntentFixture(t) // same fixed target/context; restore complete plan
	if _, err := StageSnapshotDeletePage(ctx, s, base, p); err != nil {
		t.Fatal(err)
	}
	if _, err := RunDeleteSnapshotWithIntent(ctx, s, base, c); err != nil {
		t.Fatal(err)
	}
	rel, _ := c.Ref.Path()
	delete(s.objs, s.full(rel))
	writes := len(s.writes)
	updates := s.updates
	if _, err := RunConsumeSnapshotDeleteIntent(ctx, s, r); !errors.Is(err, ErrListPageMissing) || len(s.writes) != writes || s.updates != updates {
		t.Fatalf("missing page executed: %v", err)
	}
}

func TestDeleteIntentRetryKeepsDurablePagesAcrossMetadataCAS(t *testing.T) {
	s, c, p := deleteIntentFixture(t)
	ctx := context.Background()
	base := s.h.Gen
	if _, err := StageSnapshotDeletePage(ctx, s, base, p); err != nil {
		t.Fatal(err)
	}
	writes := len(s.writes)
	// An unrelated metadata write changes the CAS base, not this captured
	// operation/target or its durable page bytes.
	next := s.h.clone()
	if err := s.UpdateHead(ctx, base, next, CauseDependentRelease); err != nil {
		t.Fatal(err)
	}
	if _, err := RunDeleteSnapshotWithIntent(ctx, s, base, c); !errors.Is(err, ErrPrecondition) {
		t.Fatalf("old base: %v", err)
	}
	if _, err := RunDeleteSnapshotWithIntent(ctx, s, s.h.Gen, c); err != nil {
		t.Fatalf("retry reminted/rejected durable intent: %v", err)
	}
	if len(s.writes) != writes+1 || s.writes[writes] != "reuse "+ListDir+"/"+c.Ref.Hash || !sameList(s.h.List, &c) {
		t.Fatal("retry must adopt metadata without rewriting page bytes")
	}
}

func TestDeleteIntentCannotUseGenericListTransitions(t *testing.T) {
	s, c, p := deleteIntentFixture(t)
	ctx := context.Background()
	base := s.h.Gen
	if _, err := StageSnapshotDeletePage(ctx, s, base, p); err != nil {
		t.Fatal(err)
	}
	if _, err := RunPublishList(ctx, s, me, c.Producer, base, c); !errors.Is(err, ErrIdentity) || s.updates != 0 {
		t.Fatalf("generic publication admitted delete intent: %v", err)
	}
	if _, err := RunDeleteSnapshotWithIntent(ctx, s, base, c); err != nil {
		t.Fatal(err)
	}
	if _, err := RunBeginClean(ctx, s, me, "generic"); err != nil {
		t.Fatal(err)
	}
	called := false
	if _, err := RunAdvanceList(ctx, s, me, "generic", func(context.Context, ListPage) error { called = true; return nil }); !errors.Is(err, ErrIdentity) || called || !sameList(s.h.List, &c) {
		t.Fatalf("generic executor consumed delete intent: %v", err)
	}
}

func TestDeleteIntentOpenActivityRefusesEffects(t *testing.T) {
	for _, activity := range []Activity{{Kind: ActSnap, Session: "cut"}, {Kind: ActClean, Session: "clean"}} {
		t.Run(string(activity.Kind), func(t *testing.T) {
			s, c, p := deleteIntentFixture(t)
			ctx := context.Background()
			r := deleteIntentReader(t, s)
			base := s.h.Gen
			if _, err := StageSnapshotDeletePage(ctx, s, base, p); err != nil {
				t.Fatal(err)
			}
			if _, err := RunDeleteSnapshotWithIntent(ctx, s, base, c); err != nil {
				t.Fatal(err)
			}
			s.h.Activity = activity
			writes, updates := len(s.writes), s.updates
			if _, err := RunConsumeSnapshotDeleteIntent(ctx, s, r); !errors.Is(err, ErrBusy) || len(s.writes) != writes || s.updates != updates || !sameList(s.h.List, &c) {
				t.Fatalf("active work allowed reclamation: %v", err)
			}
		})
	}
}

func TestDeleteIntentPublicationIsFencedBeforeAnOrdinarySweep(t *testing.T) {
	s, c, p := deleteIntentFixture(t)
	ctx := context.Background()
	base := s.h.Gen
	if _, err := StageSnapshotDeletePage(ctx, s, base, p); err != nil {
		t.Fatal(err)
	}
	// Publication has read durable pages, then stalls before its CAS. A
	// cleaning can remove them only after its Begin changed the generation.
	s.memHead.hook = func() {
		if _, err := RunBeginClean(ctx, s, me, "ordinary"); err != nil {
			t.Fatal(err)
		}
		if out, err := NewCleaner(s, nil, s, me, "ordinary").Page(ctx, ListDir, 0, []string{c.Ref.Hash}); err != nil || len(out.Names) != 1 {
			t.Fatalf("sweep: %+v %v", out, err)
		}
		if _, err := RunEndClean(ctx, s, me, "ordinary", CauseCleanEnd); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := RunDeleteSnapshotWithIntent(ctx, s, base, c); !errors.Is(err, ErrPrecondition) {
		t.Fatalf("fenced publish landed: %v", err)
	}
	if s.h.Snapshots["daily"].Gen != 4 || s.h.List != nil {
		t.Fatal("row removed after page sweep")
	}
}

type delayedIntentMark struct {
	*chainStore
	pending func() error
}

type delayedIntentDelete struct {
	*chainStore
	pending func() error
}

func (s *delayedIntentDelete) DeleteMarked(ctx context.Context, rel, mark string) error {
	s.pending = func() error { return s.chainStore.DeleteMarked(ctx, rel, mark) }
	return errKilled
}

func TestDeleteIntentRefreshedBaseFencesDelayedCleanerDelete(t *testing.T) {
	s, c, p := deleteIntentFixture(t)
	ctx := context.Background()
	if _, err := StageSnapshotDeletePage(ctx, s, s.h.Gen, p); err != nil {
		t.Fatal(err)
	}
	if _, err := RunBeginClean(ctx, s, me, "delayed-delete"); err != nil {
		t.Fatal(err)
	}
	delayed := &delayedIntentDelete{chainStore: s}
	if _, err := NewCleaner(delayed, nil, delayed, me, "delayed-delete").Page(ctx, ListDir, 0, []string{c.Ref.Hash}); !errors.Is(err, errKilled) || delayed.pending == nil {
		t.Fatalf("capture delayed delete: %v", err)
	}
	if _, err := RunEndClean(ctx, s, me, "delayed-delete", CauseCleanEnd); err != nil {
		t.Fatal(err)
	}
	if _, err := RunDeleteSnapshotWithIntent(ctx, s, s.h.Gen, c); err != nil {
		t.Fatal(err)
	}
	if err := delayed.pending(); !errors.Is(err, ErrPrecondition) {
		t.Fatalf("old delete removed published page: %v", err)
	}
	if _, found, err := s.ReadListPage(ctx, c.Ref); err != nil || !found {
		t.Fatalf("published page missing: %v", err)
	}
}

func (s *delayedIntentMark) Mark(ctx context.Context, rel string, meta ObjectMeta, mark string) error {
	// The caller loses its reply while the backend request remains pending.
	// Ending the clean session cannot retract this conditional operation.
	s.pending = func() error {
		if err := s.chainStore.Mark(ctx, rel, meta, mark); err != nil {
			return err
		}
		return s.chainStore.DeleteMarked(ctx, rel, mark)
	}
	return errKilled
}

func TestDeleteIntentRefreshedBaseFencesDelayedCleanerMark(t *testing.T) {
	s, c, p := deleteIntentFixture(t)
	ctx := context.Background()
	if _, err := StageSnapshotDeletePage(ctx, s, s.h.Gen, p); err != nil {
		t.Fatal(err)
	}
	// An earlier attempt adopted the page but did not publish. Merely using
	// a fixed adoption tag would repeat that tag at the refreshed base.
	if err := adoptDeleteIntentPage(ctx, s, s.volume, s.h.Gen, c.Ref); err != nil {
		t.Fatal(err)
	}
	if _, err := RunBeginClean(ctx, s, me, "delayed"); err != nil {
		t.Fatal(err)
	}
	delayed := &delayedIntentMark{chainStore: s}
	if _, err := NewCleaner(delayed, nil, delayed, me, "delayed").Page(ctx, ListDir, 0, []string{c.Ref.Hash}); !errors.Is(err, errKilled) || delayed.pending == nil {
		t.Fatalf("did not capture delayed mark: %v", err)
	}
	if _, err := RunEndClean(ctx, s, me, "delayed", CauseCleanEnd); err != nil {
		t.Fatal(err)
	}
	if _, err := StageSnapshotDeletePage(ctx, s, s.h.Gen, p); err != nil {
		t.Fatal(err)
	}
	if _, err := RunDeleteSnapshotWithIntent(ctx, s, s.h.Gen, c); err != nil {
		t.Fatal(err)
	}
	if err := delayed.pending(); !errors.Is(err, ErrPrecondition) {
		t.Fatalf("old cleaner removed newly reachable intent: %v", err)
	}
	if _, found, err := s.ReadListPage(ctx, c.Ref); err != nil || !found || !sameList(s.h.List, &c) {
		t.Fatalf("HEAD reaches missing intent: found%v %v", found, err)
	}
}

func TestDeleteIntentAdoptionCannotRestoreStaleTags(t *testing.T) {
	for _, absent := range []bool{false, true} {
		t.Run(map[bool]string{false: "newer-base", true: "absent"}[absent], func(t *testing.T) {
			s, c, p := deleteIntentFixture(t)
			ctx := context.Background()
			base := s.h.Gen
			if _, err := StageSnapshotDeletePage(ctx, s, base, p); err != nil {
				t.Fatal(err)
			}
			rel, _ := c.Ref.Path()
			newWriter := "newer-adopter"
			s.afterStat = func(got string) {
				if got != rel {
					return
				}
				s.afterStat = nil
				// A newer HEAD lands while the old adopter is paused after Stat.
				s.h.Gen++
				meta, _, _ := s.Stat(ctx, rel)
				if err := s.Reuse(ctx, rel, meta, newWriter); err != nil {
					t.Fatal(err)
				}
				if absent {
					s.memHead.h = nil
				}
			}
			want := ErrPrecondition
			if absent {
				want = ErrHeadAbsent
			}
			if err := adoptDeleteIntentPage(ctx, s, s.volume, base, c.Ref); !errors.Is(err, want) {
				t.Fatalf("stale adopter: %v", err)
			}
			meta, _, _ := s.Stat(ctx, rel)
			if meta.Session != newWriter {
				t.Fatal("stale adopter restored old tags")
			}
		})
	}
}

func TestDeleteIntentStagingNeverRevertsPublishedTags(t *testing.T) {
	s, c, p := deleteIntentFixture(t)
	ctx := context.Background()
	base := s.h.Gen
	if _, err := StageSnapshotDeletePage(ctx, s, base, p); err != nil {
		t.Fatal(err)
	}
	if _, err := RunDeleteSnapshotWithIntent(ctx, s, base, c); err != nil {
		t.Fatal(err)
	}
	rel, _ := c.Ref.Path()
	before, _, _ := s.Stat(ctx, rel)
	writes := len(s.writes)
	if _, err := StageSnapshotDeletePage(ctx, s, s.h.Gen, p); err != nil {
		t.Fatal(err)
	}
	after, _, _ := s.Stat(ctx, rel)
	if before != after || len(s.writes) != writes {
		t.Fatal("restaging undid publication protection")
	}
}

type changedAfterIntentAdoption struct {
	*chainStore
	change string
}

func (s *changedAfterIntentAdoption) Reuse(ctx context.Context, rel string, meta ObjectMeta, writer string) error {
	if err := s.chainStore.Reuse(ctx, rel, meta, writer); err != nil {
		return err
	}
	switch s.change {
	case "missing":
		delete(s.objs, s.full(rel))
	case "writer":
		s.objs[s.full(rel)].meta.Session = "other-attempt"
	case "marked":
		s.objs[s.full(rel)].meta.Mark = "interference"
	}
	return nil
}

func TestDeleteIntentPublicationChecksAdoptedPageMetadata(t *testing.T) {
	for _, change := range []string{"missing", "writer", "marked"} {
		t.Run(change, func(t *testing.T) {
			s, c, p := deleteIntentFixture(t)
			ctx := context.Background()
			if _, err := StageSnapshotDeletePage(ctx, s, s.h.Gen, p); err != nil {
				t.Fatal(err)
			}
			changed := &changedAfterIntentAdoption{chainStore: s, change: change}
			if _, err := RunDeleteSnapshotWithIntent(ctx, changed, s.h.Gen, c); !errors.Is(err, ErrPrecondition) || s.updates != 0 || s.h.Snapshots["daily"].Gen != 4 {
				t.Fatalf("published without this attempt's unmarked page: %v", err)
			}
		})
	}
}

type heldGenericIntentStage struct {
	*chainStore
	beforeStat func()
}

func (s *heldGenericIntentStage) Stat(ctx context.Context, rel string) (ObjectMeta, bool, error) {
	if s.beforeStat != nil {
		f := s.beforeStat
		s.beforeStat = nil
		f()
	}
	return s.chainStore.Stat(ctx, rel)
}

func TestGenericIntentStagingCannotUndoRefreshedPublication(t *testing.T) {
	s, c, p := deleteIntentFixture(t)
	ctx := context.Background()
	s.h.Activity = Activity{Kind: ActSnap, Session: p.Producer}
	if _, err := StageSnapshotDeletePage(ctx, s, s.h.Gen, p); err != nil {
		t.Fatal(err)
	}
	var pending func() error
	held := &heldGenericIntentStage{chainStore: s}
	held.beforeStat = func() {
		if _, err := RunAbort(ctx, s, me, p.Producer, CauseSessionRollback); err != nil {
			t.Fatal(err)
		}
		if _, err := RunBeginClean(ctx, s, me, "old-clean"); err != nil {
			t.Fatal(err)
		}
		delayed := &delayedIntentMark{chainStore: s}
		if _, err := NewCleaner(delayed, nil, delayed, me, "old-clean").Page(ctx, ListDir, 0, []string{c.Ref.Hash}); !errors.Is(err, errKilled) {
			t.Fatal(err)
		}
		pending = delayed.pending
		if _, err := RunEndClean(ctx, s, me, "old-clean", CauseCleanEnd); err != nil {
			t.Fatal(err)
		}
		if _, err := RunDeleteSnapshotWithIntent(ctx, s, s.h.Gen, c); err != nil {
			t.Fatal(err)
		}
	}
	_, err := StageListPage(ctx, held, me, p.Producer, p)
	if pending != nil {
		if removal := pending(); !errors.Is(removal, ErrPrecondition) {
			t.Fatalf("generic staging restored old cleaner authority: %v", removal)
		}
	}
	if !errors.Is(err, ErrIdentity) || pending != nil {
		t.Fatalf("generic intent staging reached object I/O: %v", err)
	}
}
