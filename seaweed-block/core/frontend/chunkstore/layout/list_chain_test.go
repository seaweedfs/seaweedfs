package layout

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"testing/synctest"
)

func TestListCursorGoldenBytes(t *testing.T) {
	const golden = `{"version":1,"volume_id":"00112233445566778899aabbccddeeff","epoch":1,"holder":"a","claim_id":"k","activity":{"kind":"idle"},"position":0,"list":{"ref":{"hash":"1111111111111111111111111111111111111111111111111111111111111111","pages":1},"kind":"drop","producer":"s1","generation":8}}`
	id, _ := ParseVolumeID("00112233445566778899aabbccddeeff")
	h, err := DecodeHead([]byte(golden), 8, id)
	if err != nil {
		t.Fatal(err)
	}
	if h.List == nil || h.List.Generation != 8 || h.List.Ref.Pages != 1 || h.List.Producer != "s1" {
		t.Fatalf("wrong golden facts: %+v", h.List)
	}
	raw, err := h.Encode()
	if err != nil || !bytes.Equal(raw, []byte(golden)) {
		t.Fatalf("golden changed: %s %v", raw, err)
	}
}

// A public chain read must authenticate the context, not only each page's hash.
func TestReadListChainRejectsMissingAndForeignContinuation(t *testing.T) {
	ctx := context.Background()
	tail := ListPage{VolumeID: idFor("v1"), Kind: ListDrop, Producer: "s1", Generation: 8, Pages: 1,
		Entries: []string{RootName{Hash: Sum([]byte("tail"))}.Path()}}
	tr, _ := tail.Ref()
	head := tail
	head.Pages, head.Next = 2, &tr
	head.Entries = []string{RootName{Hash: Sum([]byte("head"))}.Path()}
	hr, _ := head.Ref()
	raw, _ := head.Encode()
	f := &chainFiles{data: map[string][]byte{hr.Hash: raw}}
	cursor := ListCursor{Ref: hr, Kind: ListDrop, Producer: "s1", Generation: 8}
	if err := ReadListChain(ctx, f, idFor("v1"), cursor, nil); !errors.Is(err, ErrListPageMissing) {
		t.Fatalf("missing continuation: %v", err)
	}
	// The new continuation has valid bytes/hash but belongs to another producer.
	tail.Producer = "other"
	tr, _ = tail.Ref()
	head.Next = &tr
	hr, _ = head.Ref()
	raw, _ = head.Encode()
	f.data[hr.Hash] = raw
	raw, _ = tail.Encode()
	f.data[tr.Hash] = raw
	cursor.Ref = hr
	if err := ReadListChain(ctx, f, idFor("v1"), cursor, nil); !errors.Is(err, ErrIdentity) {
		t.Fatalf("foreign continuation: %v", err)
	}
}

func TestReadListChainContextBeforeConsumerEffects(t *testing.T) {
	for name, change := range map[string]func(*ListPage){
		"kind":       func(p *ListPage) { p.Kind = ListUploadIntent },
		"generation": func(p *ListPage) { p.Generation++ },
		"target":     func(p *ListPage) { p.Target = &SnapshotTarget{Name: "other", Gen: 4} },
	} {
		t.Run(name, func(t *testing.T) {
			s, c, p := chainFixture(t)
			change(&p)
			ref, err := p.Ref()
			if err != nil {
				t.Fatal(err)
			}
			raw, _ := p.Encode()
			rel, _ := ref.Path()
			s.put(rel, raw, "s1")
			c.Ref = ref // correct content hash/count, deliberately wrong HEAD context
			s.h.List, s.h.Activity = c.clone(), Activity{Kind: ActClean, Session: "clean"}
			called := false
			_, err = ConsumeListPage(context.Background(), s, me, "clean", func(context.Context, ListPage) error { called = true; return nil })
			if !errors.Is(err, ErrIdentity) || called || s.updates != 0 {
				t.Fatalf("context mismatch executed: %v called%v", err, called)
			}
		})
	}
}

type chainFiles struct{ data map[string][]byte }

func (f *chainFiles) ReadListPage(_ context.Context, ref ListRef) ([]byte, bool, error) {
	b, ok := f.data[ref.Hash]
	return b, ok, nil
}

func TestListCursorHeadBytes(t *testing.T) {
	h := idleHead()
	h.Version = HeadVersion1
	h.List = &ListCursor{Ref: ListRef{Hash: Sum([]byte("page")).String(), Pages: 1}, Kind: ListDrop, Producer: "s1", Generation: 7}
	raw, err := h.Encode()
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeHead(raw, h.Gen, h.VolumeID)
	if err != nil || !sameList(got.List, h.List) {
		t.Fatalf("roundtrip: %+v %v", got.List, err)
	}
	got.List.Producer = "changed"
	if h.List.Producer != "s1" {
		t.Fatal("decode aliases source")
	}
	h.Version = 0
	if _, err := h.Encode(); err == nil {
		t.Fatal("legacy writer accepted list field")
	}
}

type chainStore struct {
	*memHead
	*memObjects
}

func (s *chainStore) ReadListPage(_ context.Context, ref ListRef) ([]byte, bool, error) {
	rel, err := ref.Path()
	if err != nil {
		return nil, false, err
	}
	o, ok := s.objs[s.full(rel)]
	if !ok {
		return nil, false, nil
	}
	return append([]byte(nil), o.data...), true, nil
}
func chainFixture(t *testing.T) (*chainStore, ListCursor, ListPage) {
	t.Helper()
	h := snapHead("s1")
	h, _, _ = h.StampSnapshotGenerations()
	s := &chainStore{memHead: &memHead{h: &h}, memObjects: newMemObjects(volRoot)}
	s.volume = h.VolumeID
	p := ListPage{VolumeID: h.VolumeID, Kind: ListDrop, Producer: "s1", Generation: h.Gen + 1, Pages: 1,
		Entries: []string{RootName{Hash: Sum([]byte("candidate"))}.Path()}}
	r, _ := p.Ref()
	return s, ListCursor{Ref: r, Kind: p.Kind, Producer: p.Producer, Generation: p.Generation}, p
}

func TestPublishList_Closure(t *testing.T) {
	s, c, p := chainFixture(t)
	ctx := context.Background()
	base := s.h.Gen
	if _, err := RunPublishList(ctx, s, me, "s1", base, c); !errors.Is(err, ErrListPageMissing) || s.updates != 0 {
		t.Fatalf("HEAD named unwritten page: %v updates=%d", err, s.updates)
	}
	if _, err := StageListPage(ctx, s, me, "s1", p); err != nil {
		t.Fatal(err)
	}
	h, err := RunPublishList(ctx, s, me, "s1", base, c)
	if err != nil || !sameList(h.List, &c) {
		t.Fatalf("publish: %+v %v", h.List, err)
	}
	if _, err := RunPublishList(ctx, s, me, "s1", base, c); err != nil || s.updates != 1 {
		t.Fatalf("replay: %v updates=%d", err, s.updates)
	}
}

func publishedChain(t *testing.T) (*chainStore, ListCursor) {
	t.Helper()
	s, c, p := chainFixture(t)
	ctx := context.Background()
	if _, err := StageListPage(ctx, s, me, "s1", p); err != nil {
		t.Fatal(err)
	}
	if _, err := RunPublishList(ctx, s, me, "s1", s.h.Gen, c); err != nil {
		t.Fatal(err)
	}
	if _, err := RunAbort(ctx, s, me, "s1", CauseSessionRollback); err != nil {
		t.Fatal(err)
	}
	if _, err := RunBeginClean(ctx, s, me, "clean"); err != nil {
		t.Fatal(err)
	}
	return s, c
}

func TestAdvanceList_Closure(t *testing.T) {
	s, c := publishedChain(t)
	ctx := context.Background()
	writes := s.updates
	_, err := ConsumeListPage(ctx, s, me, "clean", func(context.Context, ListPage) error { return errKilled })
	if !errors.Is(err, errKilled) || !sameList(s.h.List, &c) || s.updates != writes {
		t.Fatalf("failed effects moved cursor: %v", err)
	}
	applied := 0
	done, err := ConsumeListPage(ctx, s, me, "clean", func(context.Context, ListPage) error { applied++; return nil })
	if err != nil || !done || applied != 1 || s.h.List != nil {
		t.Fatalf("consume: done=%v applied=%d err=%v", done, applied, err)
	}
	if _, found, _ := s.ReadListPage(ctx, c.Ref); !found {
		t.Fatal("consumer retired before reachability sweep")
	}
}

func TestListSweepSpareSessionAndReachableTail(t *testing.T) {
	ctx := context.Background()
	s, c, p := chainFixture(t)
	if _, err := StageListPage(ctx, s, me, "s1", p); err != nil {
		t.Fatal(err)
	}
	// A cleanup pass cannot coexist with the publication's session, including
	// when its CAS result is unknown. No page may disappear in that interval.
	cleaner := NewCleaner(s, nil, s, me, "clean")
	if _, err := cleaner.Page(ctx, ListDir, 0, []string{c.Ref.Hash}); !errors.Is(err, ErrNoSession) {
		t.Fatalf("open-session sweep: %v", err)
	}
	if _, err := RunPublishList(ctx, s, me, "s1", s.h.Gen, c); err != nil {
		t.Fatal(err)
	}
	if _, err := RunAbort(ctx, s, me, "s1", CauseSessionRollback); err != nil {
		t.Fatal(err)
	}
	if _, err := RunBeginClean(ctx, s, me, "clean"); err != nil {
		t.Fatal(err)
	}
	if out, err := cleaner.Page(ctx, ListDir, 0, []string{c.Ref.Hash}); err != nil || len(out.Names) != 0 {
		t.Fatalf("reached page removed: %+v %v", out, err)
	}
	if _, err := ConsumeListPage(ctx, s, me, "clean", func(context.Context, ListPage) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if out, err := cleaner.Page(ctx, ListDir, 0, []string{c.Ref.Hash}); err != nil || len(out.Names) != 1 {
		t.Fatalf("retired page not reclaimed: %+v %v", out, err)
	}
}

func TestRunPublishList_InterruptAtEveryStep(t *testing.T) {
	for _, after := range []bool{false, true} {
		t.Run(map[bool]string{false: "before", true: "lost-reply"}[after], func(t *testing.T) {
			ctx := context.Background()
			s, c, p := chainFixture(t)
			base := s.h.Gen
			if _, err := StageListPage(ctx, s, me, "s1", p); err != nil {
				t.Fatal(err)
			}
			s.memHead.killAt, s.memHead.after = 1, after
			if _, err := RunPublishList(ctx, s, me, "s1", base, c); !errors.Is(err, errKilled) {
				t.Fatalf("kill: %v", err)
			}
			if _, found, _ := s.ReadListPage(ctx, c.Ref); !found {
				t.Fatal("unknown publish discarded page")
			}
			s.memHead.dead, s.memHead.killAt = false, 0
			if _, err := RunPublishList(ctx, s, me, "s1", base, c); err != nil {
				t.Fatal(err)
			}
			if !sameList(s.h.List, &c) {
				t.Fatal("restart did not settle publication")
			}
		})
	}
}

func TestRunAdvanceList_InterruptAtEveryStep(t *testing.T) {
	for _, after := range []bool{false, true} {
		t.Run(map[bool]string{false: "before", true: "lost-reply"}[after], func(t *testing.T) {
			ctx := context.Background()
			s, c := publishedChain(t)
			s.memHead.killAt, s.memHead.after = s.updates+1, after
			applied := 0
			effect := func(context.Context, ListPage) error { applied++; return nil }
			if _, err := ConsumeListPage(ctx, s, me, "clean", effect); !errors.Is(err, errKilled) {
				t.Fatalf("kill: %v", err)
			}
			if _, found, _ := s.ReadListPage(ctx, c.Ref); !found {
				t.Fatal("unknown cursor discarded page")
			}
			s.memHead.dead, s.memHead.killAt = false, 0
			if done, err := ConsumeListPage(ctx, s, me, "clean", effect); err != nil || !done {
				t.Fatalf("restart: %v %v", done, err)
			}
			want := 2
			if after {
				want = 1
			}
			if applied != want {
				t.Fatalf("effects=%d want%d", applied, want)
			}
		})
	}
}

func TestListSharedTailSurvivesAbandonedChainAndResumes(t *testing.T) {
	ctx := context.Background()
	s, c, tail := chainFixture(t)
	tr, err := StageListPage(ctx, s, me, "s1", tail)
	if err != nil {
		t.Fatal(err)
	}
	head := tail
	head.Pages, head.Next = 2, &tr
	head.Entries = []string{RootName{Hash: Sum([]byte("head-candidate"))}.Path()}
	hr, err := StageListPage(ctx, s, me, "s1", head)
	if err != nil {
		t.Fatal(err)
	}
	abandoned := head
	abandoned.Entries = []string{RootName{Hash: Sum([]byte("abandoned-candidate"))}.Path()}
	ar, err := StageListPage(ctx, s, me, "s1", abandoned)
	if err != nil {
		t.Fatal(err)
	}
	c.Ref = hr
	if _, err := RunPublishList(ctx, s, me, "s1", s.h.Gen, c); err != nil {
		t.Fatal(err)
	}
	if _, err := RunAbort(ctx, s, me, "s1", CauseSessionRollback); err != nil {
		t.Fatal(err)
	}
	if _, err := RunBeginClean(ctx, s, me, "clean"); err != nil {
		t.Fatal(err)
	}
	cleaner := NewCleaner(s, nil, s, me, "clean")
	// The abandoned chain contains the live chain's tail. Membership in the
	// abandoned attempt cannot authorize deleting that shared tail.
	for _, ref := range []ListRef{ar, tr} {
		out, err := cleaner.Page(ctx, ListDir, 0, []string{ref.Hash})
		if err != nil {
			t.Fatal(err)
		}
		want := 0
		if ref == ar {
			want = 1
		}
		if len(out.Names) != want {
			t.Fatalf("sweep %s: %+v want%d", ref.Hash, out, want)
		}
	}
	seen := map[string]int{}
	effect := func(_ context.Context, p ListPage) error {
		for _, rel := range p.Entries {
			seen[rel]++
		}
		return nil
	}
	done, err := ConsumeListPage(ctx, s, me, "clean", effect)
	if err != nil || done || s.h.List.Ref != tr {
		t.Fatalf("first page: done=%v err=%v", done, err)
	}
	// No process memory survives here: reconstruct the cleaner and reread HEAD.
	cleaner = NewCleaner(s, nil, s, me, "clean")
	if out, err := cleaner.Page(ctx, ListDir, 0, []string{hr.Hash}); err != nil || len(out.Names) != 1 {
		t.Fatalf("retire head: %+v %v", out, err)
	}
	if _, found, _ := s.ReadListPage(ctx, tr); !found {
		t.Fatal("unread tail lost")
	}
	done, err = ConsumeListPage(ctx, s, me, "clean", effect)
	if err != nil || !done || seen[head.Entries[0]] != 1 || seen[tail.Entries[0]] != 1 {
		t.Fatalf("resume: %+v %v %v", seen, done, err)
	}
}

func TestListMissingConsumerPageNeverCompletes(t *testing.T) {
	s, c := publishedChain(t)
	rel, _ := c.Ref.Path()
	delete(s.objs, s.full(rel))
	writes := s.updates
	called := false
	_, err := ConsumeListPage(context.Background(), s, me, "clean", func(context.Context, ListPage) error { called = true; return nil })
	if !errors.Is(err, ErrListPageMissing) || called || s.updates != writes || !sameList(s.h.List, &c) {
		t.Fatalf("missing consumed: %v called=%v", err, called)
	}
}

func TestListSessionEndedDuringPageWriteCannotPublish(t *testing.T) {
	ctx := context.Background()
	s, c, p := chainFixture(t)
	base := s.h.Gen
	s.memObjects.hook = func(_, _ string) {
		s.memObjects.hook = nil
		if _, err := RunAbort(ctx, s, me, "s1", CauseSessionRollback); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := StageListPage(ctx, s, me, "s1", p); err != nil {
		t.Fatal(err)
	}
	if _, err := RunPublishList(ctx, s, me, "s1", base, c); !errors.Is(err, ErrNoSession) {
		t.Fatalf("ended session published: %v", err)
	}
	if s.h.List != nil {
		t.Fatal("orphan published")
	}
	if _, err := RunBeginClean(ctx, s, me, "clean"); err != nil {
		t.Fatal(err)
	}
	if out, err := NewCleaner(s, nil, s, me, "clean").Page(ctx, ListDir, 0, []string{c.Ref.Hash}); err != nil || len(out.Names) != 1 {
		t.Fatalf("orphan not swept: %+v %v", out, err)
	}
}

func TestListPublicationStampsLegacyInSameCAS(t *testing.T) {
	s, c, p := chainFixture(t)
	old := s.h.Snapshots["daily"]
	old.Gen = 4
	s.h.Snapshots["published"] = old
	ctx := context.Background()
	if _, err := StageListPage(ctx, s, me, "s1", p); err != nil {
		t.Fatal(err)
	}
	h, err := RunPublishList(ctx, s, me, "s1", s.h.Gen, c)
	if err != nil {
		t.Fatal(err)
	}
	if h.Snapshots["daily"].Gen != h.Gen || h.Snapshots["published"].Gen != 4 || s.updates != 1 {
		t.Fatalf("stamp must share publication CAS without remint: %+v writes%d", h.Snapshots, s.updates)
	}
}

func TestListWritesMatchExportedCensus(t *testing.T) {
	raw, err := os.ReadFile("head-write-census.json")
	if err != nil {
		t.Fatal(err)
	}
	var census exportedHeadCensus
	if err := json.Unmarshal(raw, &census); err != nil {
		t.Fatal(err)
	}
	masks := map[HeadWriteCause]map[string]bool{}
	for _, r := range census.Rows {
		masks[r.Cause] = map[string]bool{}
		for _, k := range r.MayChange {
			masks[r.Cause][k] = true
		}
	}
	check := func(cause HeadWriteCause, before, after Head) {
		t.Helper()
		assertReservedLists(t, before, after)
		if after.Gen != before.Gen+1 {
			t.Fatal("missing generation step")
		}
		for _, field := range changedCensusGroups(before, after) {
			if !masks[cause][field] {
				t.Fatalf("%s changes undeclared %s", cause, field)
			}
		}
	}
	ctx := context.Background()
	s, c, p := chainFixture(t)
	s.h.Lists = reservedListsFixture(t)
	if _, err := StageListPage(ctx, s, me, "s1", p); err != nil {
		t.Fatal(err)
	}
	before := s.h.clone()
	after, err := RunPublishList(ctx, s, me, "s1", before.Gen, c)
	if err != nil {
		t.Fatal(err)
	}
	check(CauseListPublish, before, after)
	if _, err := RunAbort(ctx, s, me, "s1", CauseSessionRollback); err != nil {
		t.Fatal(err)
	}
	if _, err := RunBeginClean(ctx, s, me, "clean"); err != nil {
		t.Fatal(err)
	}
	before = s.h.clone()
	after, err = RunAdvanceList(ctx, s, me, "clean", func(context.Context, ListPage) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	check(CauseListAdvance, before, after)
	s, c, p = deleteIntentFixture(t)
	s.h.Lists = reservedListsFixture(t)
	r := deleteIntentReader(t, s)
	before = s.h.clone()
	if _, err := StageSnapshotDeletePage(ctx, s, before.Gen, p); err != nil {
		t.Fatal(err)
	}
	after, err = RunDeleteSnapshotWithIntent(ctx, s, before.Gen, c)
	if err != nil {
		t.Fatal(err)
	}
	check(CauseSnapshotDeleteIntent, before, after)
	before = s.h.clone()
	after, err = RunConsumeSnapshotDeleteIntent(ctx, s, r)
	if err != nil {
		t.Fatal(err)
	}
	check(CauseListAdvance, before, after)

	s, expectation, _ := repairFixture(t)
	s.h.Lists = reservedListsFixture(t)
	before = s.h.clone()
	after, err = RunRepairDeleteIntent(ctx, s, expectation)
	if err != nil {
		t.Fatal(err)
	}
	check(CauseRepairDeleteIntent, before, after)
}

func TestMaintenanceListPreparationReportsOnlyAuthenticatedPages(t *testing.T) {
	s, c, p := chainFixture(t)
	if _, err := StageListPage(context.Background(), s, me, "s1", p); err != nil {
		t.Fatal(err)
	}
	count := 0
	ctx := maintenanceReads(WithMaintenanceProgress(context.Background(), func(MaintenancePosition) { count++ }), 2)
	if _, err := readListPage(ctx, s, p.VolumeID, c); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("completed page not reported: %d", count)
	}
	c.Producer = "foreign"
	if _, err := readListPage(ctx, s, p.VolumeID, c); !errors.Is(err, ErrIdentity) {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatal("failed preparation earned progress")
	}
}

type maintenanceOrderedTags struct {
	ObjectStore
	first      string
	release    <-chan struct{}
	secondDone chan struct{}
	failFirst  bool
}

func (s maintenanceOrderedTags) Stat(ctx context.Context, rel string) (ObjectMeta, bool, error) {
	if rel == s.first {
		select {
		case <-ctx.Done():
			return ObjectMeta{}, false, ctx.Err()
		case <-s.release:
		}
		if s.failFirst {
			return ObjectMeta{}, false, ErrPrecondition
		}
	} else {
		defer close(s.secondDone)
	}
	return s.ObjectStore.Stat(ctx, rel)
}

func TestMaintenanceTagPositionCountsCompletedWorkOnly(t *testing.T) {
	for _, failed := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			s, _, p := chainFixture(t)
			ref, err := StageListPage(context.Background(), s, me, "s1", p)
			if err != nil {
				t.Fatal(err)
			}
			p.Entries = []string{RootName{Hash: Sum([]byte("other"))}.Path()}
			other, err := StageListPage(context.Background(), s, me, "s1", p)
			if err != nil {
				t.Fatal(err)
			}
			first, _ := ref.Path()
			release := make(chan struct{})
			second := make(chan struct{})
			obj := maintenanceOrderedTags{ObjectStore: s, first: first, release: release, secondDone: second, failFirst: failed}
			reports := make(chan MaintenancePosition, 4)
			ctx := WithMaintenanceProgress(context.Background(), func(p MaintenancePosition) { reports <- p })
			cleaner := NewCleaner(s, nil, obj, me, "not-open")
			done := make(chan struct{})
			go func() { defer close(done); _, _ = cleaner.Page(ctx, ListDir, 0, []string{ref.Hash, other.Hash}) }()
			<-second
			synctest.Wait()
			select {
			case got := <-reports:
				if got[3] != 1 || got[4] != 1 {
					t.Errorf("completed later job not counted once: %v", got)
				}
			default:
				t.Error("pending earlier job hid completed work")
			}
			close(release)
			<-done
			if failed {
				if len(reports) != 0 {
					t.Fatal("failed job earned progress")
				}
			} else {
				select {
				case got := <-reports:
					if got[3] != 1 || got[4] != 2 {
						t.Fatalf("completed position=%v", got)
					}
				default:
					t.Fatal("completed job not reported")
				}
			}
		})
	}
}
