package layout

import (
	"context"
	"errors"
	"testing"
)

// staleWriteLandsBeforeAdoption is the store as the second run of a snapshot
// delete sees it when the first run's stalled page update lands between the
// second run's read of the page and its adoption: the page then carries the
// first run's writer tag and the data reference of a page a cleaning pass
// deleted, whose data is freed.
type staleWriteLandsBeforeAdoption struct {
	*chainStore
	rel       string
	staleTag  string
	landed    bool
	dataFreed bool
}

func (s *staleWriteLandsBeforeAdoption) Stat(ctx context.Context, rel string) (ObjectMeta, bool, error) {
	if rel == s.rel && !s.landed {
		s.landed = true
		if o, ok := s.objs[s.full(rel)]; ok {
			o.meta.Session = s.staleTag
		}
		s.dataFreed = true
	}
	return s.chainStore.Stat(ctx, rel)
}

func (s *staleWriteLandsBeforeAdoption) ReadListPage(ctx context.Context, ref ListRef) ([]byte, bool, error) {
	if rel, _ := ref.Path(); s.dataFreed && rel == s.rel {
		return nil, false, errors.New("the page's data was freed")
	}
	return s.chainStore.ReadListPage(ctx, ref)
}

// The second run of a snapshot delete must not publish an intent whose page
// lost its data to the first run's stalled update. The first run checked its
// window and looked the page up, then stalled; a cleaning pass deleted the
// unlinked page; the second run staged it again and read it; then the first
// run's update landed, before the second run adopted the page. Published,
// such an intent could never be consumed: every later snapshot delete on the
// volume would be refused and its cleaning would stop.
func TestASnapshotDeleteIsNotPublishedOverAPageWhoseDataWasFreed(t *testing.T) {
	s, c, p := deleteIntentFixture(t)
	ctx := context.Background()
	firstBase := s.h.Gen
	if _, err := StageSnapshotDeletePage(ctx, s, firstBase, p); err != nil {
		t.Fatal(err)
	}
	rel, err := c.Ref.Path()
	if err != nil {
		t.Fatal(err)
	}
	// A cleaning pass (two HEAD generations) deletes the unlinked page, and
	// the second run stages it again at the new base.
	s.h.Gen = firstBase + 2
	delete(s.objs, s.full(rel))
	secondBase := s.h.Gen
	if _, err := StageSnapshotDeletePage(ctx, s, secondBase, p); err != nil {
		t.Fatal(err)
	}
	st := &staleWriteLandsBeforeAdoption{chainStore: s, rel: rel, staleTag: deleteIntentWriter(firstBase, c.Ref)}
	_, publishErr := RunDeleteSnapshotWithIntent(ctx, st, secondBase, c)

	if !st.landed {
		t.Fatal("fixture: the stale update never landed (the adoption did not Stat the page)")
	}
	if s.h.List != nil {
		t.Fatalf("the intent was published over a page whose data was freed: HEAD list %+v (publish: %v)", s.h.List, publishErr)
	}
	if publishErr == nil {
		t.Fatal("publishing over a page whose data was freed answered nil, want a refusal")
	}
}
