package layout

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"
)

// VolDelSweep r3 pins RT at 30 s. These controls require a staging-owned deadline,
// established at HEAD check and unchanged through the actual write.
type stageDeadlineProbe struct {
	*chainStore
	parentDeadline      time.Time
	allowParentDeadline bool
	headBudget          time.Duration
	checkedDeadline     time.Time
	writes              int
}

func (s *stageDeadlineProbe) ReadHead(ctx context.Context) (Head, bool, error) {
	deadline, ok := ctx.Deadline()
	if !ok || !deadline.Before(s.parentDeadline) && !(s.allowParentDeadline && deadline.Equal(s.parentDeadline)) {
		return Head{}, false, errors.New("staging HEAD check has no request-owned RT deadline")
	}
	s.headBudget = time.Until(deadline)
	s.checkedDeadline = deadline
	return s.chainStore.ReadHead(ctx)
}

func (s *stageDeadlineProbe) Stat(ctx context.Context, rel string) (ObjectMeta, bool, error) {
	if !s.checkedDeadline.IsZero() {
		// Consume part of the interval after HEAD check but before the write.
		delay := time.Until(s.checkedDeadline) / 2
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return ObjectMeta{}, false, ctx.Err()
		}
	}
	return s.chainStore.Stat(ctx, rel)
}

func (s *stageDeadlineProbe) waitWrite(ctx context.Context) error {
	s.writes++
	deadline, ok := ctx.Deadline()
	if !ok || !deadline.Equal(s.checkedDeadline) {
		return fmt.Errorf("staging write renewed RT after its HEAD check: head=%v write=%v", s.checkedDeadline, deadline)
	}
	<-ctx.Done()
	return ctx.Err() // A context-aware backend never applies the expired write.
}
func (s *stageDeadlineProbe) Create(ctx context.Context, _ string, _ []byte, _ string) error {
	return s.waitWrite(ctx)
}
func (s *stageDeadlineProbe) Reuse(ctx context.Context, _ string, _ ObjectMeta, _ string) error {
	return s.waitWrite(ctx)
}

func TestListStagingWriteDeadlineStartsAtItsOwnHeadCheck(t *testing.T) {
	for _, kind := range []string{"snapshot-create", "holder-create", "adopt-reuse"} {
		t.Run(kind, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				parent, cancel := context.WithTimeout(context.Background(), 24*time.Hour)
				defer cancel()
				parentDeadline, _ := parent.Deadline()
				var st *chainStore
				var p ListPage
				if kind == "holder-create" {
					st, _, p = chainFixture(t)
				} else {
					st, _, p = deleteIntentFixture(t)
				}
				ref, err := p.Ref()
				if err != nil {
					t.Fatal(err)
				}
				rel, _ := ref.Path()
				if kind == "adopt-reuse" {
					if _, err := StageSnapshotDeletePage(parent, st, st.h.Gen, p); err != nil {
						t.Fatal(err)
					}
				}
				probe := &stageDeadlineProbe{chainStore: st, parentDeadline: parentDeadline}
				switch kind {
				case "snapshot-create":
					_, err = StageSnapshotDeletePage(parent, probe, st.h.Gen, p)
				case "holder-create":
					_, err = StageListPage(parent, probe, me, "s1", p)
				case "adopt-reuse":
					err = adoptDeleteIntentPage(parent, probe, st.volume, st.h.Gen, ref)
				}
				if !errors.Is(err, context.DeadlineExceeded) || probe.writes != 1 {
					t.Fatalf("staging must expire from HEAD check, not parent/write start: writes=%d err=%v", probe.writes, err)
				}
				if probe.headBudget != 30*time.Second {
					t.Fatalf("RT at HEAD check = %v, want 30s", probe.headBudget)
				}
				if parent.Err() != nil {
					t.Fatal("staging used up the parent operation deadline")
				}
				if kind == "adopt-reuse" {
					meta, _, err := st.Stat(parent, rel)
					if err != nil || meta.Session != p.Producer {
						t.Fatalf("expired reuse changed tags: %+v %v", meta, err)
					}
				} else if _, found, err := st.Stat(parent, rel); err != nil || found {
					t.Fatalf("expired create landed: found=%v err=%v", found, err)
				}
			})
		})
	}
}

func TestListStagingHonorsEarlierParentDeadline(t *testing.T) {
	for _, kind := range []string{"snapshot-create", "holder-create", "adopt-reuse"} {
		t.Run(kind, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				parent, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				deadline, _ := parent.Deadline()
				var st *chainStore
				var p ListPage
				if kind == "holder-create" {
					st, _, p = chainFixture(t)
				} else {
					st, _, p = deleteIntentFixture(t)
				}
				ref, _ := p.Ref()
				if kind == "adopt-reuse" {
					if _, err := StageSnapshotDeletePage(parent, st, st.h.Gen, p); err != nil {
						t.Fatal(err)
					}
				}
				probe := &stageDeadlineProbe{chainStore: st, parentDeadline: deadline, allowParentDeadline: true}
				var err error
				switch kind {
				case "snapshot-create":
					_, err = StageSnapshotDeletePage(parent, probe, st.h.Gen, p)
				case "holder-create":
					_, err = StageListPage(parent, probe, me, "s1", p)
				case "adopt-reuse":
					err = adoptDeleteIntentPage(parent, probe, st.volume, st.h.Gen, ref)
				}
				if !errors.Is(err, context.DeadlineExceeded) || parent.Err() != context.DeadlineExceeded || probe.headBudget != 10*time.Second || probe.writes != 1 {
					t.Fatalf("parent deadline changed: budget=%v writes=%d parent=%v err=%v", probe.headBudget, probe.writes, parent.Err(), err)
				}
			})
		})
	}
}

type retryStageDeadlineStore struct {
	*chainStore
	checks    int
	writes    int
	deadlines []time.Time
}

func (s *retryStageDeadlineStore) ReadHead(ctx context.Context) (Head, bool, error) {
	deadline, ok := ctx.Deadline()
	if !ok || time.Until(deadline) != 30*time.Second {
		return Head{}, false, errors.New("retry did not acquire its own 30s check")
	}
	s.deadlines = append(s.deadlines, deadline)
	s.checks++
	return s.chainStore.ReadHead(ctx)
}
func (s *retryStageDeadlineStore) Reuse(ctx context.Context, rel string, meta ObjectMeta, session string) error {
	s.writes++
	if s.checks != s.writes {
		return errors.New("retry wrote without a fresh HEAD check")
	}
	timer := time.NewTimer(20 * time.Second)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		return ctx.Err()
	}
	if s.writes == 1 {
		return ErrPrecondition
	}
	return s.chainStore.Reuse(ctx, rel, meta, session)
}
func TestListStagingAdoptionRetryGetsFreshCheckAndDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		st, ref, page := deleteIntentFixture(t)
		if _, err := StageSnapshotDeletePage(ctx, st, st.h.Gen, page); err != nil {
			t.Fatal(err)
		}
		probe := &retryStageDeadlineStore{chainStore: st}
		started := time.Now()
		if err := adoptDeleteIntentPage(ctx, probe, st.volume, st.h.Gen, ref.Ref); err != nil {
			t.Fatal(err)
		}
		if probe.checks != 2 || probe.writes != 2 || time.Since(started) != 40*time.Second || !probe.deadlines[1].After(probe.deadlines[0]) {
			t.Fatalf("retry shared an old check/deadline: checks=%d writes=%d elapsed=%v deadlines=%v", probe.checks, probe.writes, time.Since(started), probe.deadlines)
		}
	})
}

type stageStatDeadlineStore struct {
	*chainStore
	stats  int
	checks int
}

func (s *stageStatDeadlineStore) Stat(ctx context.Context, _ string) (ObjectMeta, bool, error) {
	s.stats++
	d, ok := ctx.Deadline()
	if !ok || time.Until(d) > 30*time.Second {
		return ObjectMeta{}, false, errors.New("staging Stat lacks the attempt's RT deadline")
	}
	<-ctx.Done()
	return ObjectMeta{}, false, ctx.Err()
}
func (s *stageStatDeadlineStore) ReadHead(ctx context.Context) (Head, bool, error) {
	s.checks++
	return s.chainStore.ReadHead(ctx)
}
func TestListStagingBoundsStatBeforeAnyWrite(t *testing.T) {
	for _, kind := range []string{"snapshot-create", "holder-create", "adopt-reuse"} {
		t.Run(kind, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var st *chainStore
				var p ListPage
				if kind == "holder-create" {
					st, _, p = chainFixture(t)
				} else {
					st, _, p = deleteIntentFixture(t)
				}
				ref, _ := p.Ref()
				if kind == "adopt-reuse" {
					if _, err := StageSnapshotDeletePage(context.Background(), st, st.h.Gen, p); err != nil {
						t.Fatal(err)
					}
				}
				probe := &stageStatDeadlineStore{chainStore: st}
				started := time.Now()
				var err error
				switch kind {
				case "snapshot-create":
					_, err = StageSnapshotDeletePage(context.Background(), probe, st.h.Gen, p)
				case "holder-create":
					_, err = StageListPage(context.Background(), probe, me, "s1", p)
				case "adopt-reuse":
					err = adoptDeleteIntentPage(context.Background(), probe, st.volume, st.h.Gen, ref)
				}
				wantChecks := 1
				if kind == "adopt-reuse" {
					wantChecks = 0
				}
				if !errors.Is(err, context.DeadlineExceeded) || time.Since(started) != 30*time.Second || probe.stats != 1 || probe.checks != wantChecks {
					t.Fatalf("Stat exceeded attempt: elapsed=%v stats=%d checks=%d err=%v", time.Since(started), probe.stats, probe.checks, err)
				}
			})
		})
	}
}
