package layout

import (
	"bytes"
	"context"
	"errors"
	"testing"
)

func repairFixture(t *testing.T) (*chainStore, RepairIntentExpectation, ListPage) {
	t.Helper()
	s, cursor, page := deleteIntentFixture(t)
	s.h.List = &cursor
	delete(s.h.Snapshots, cursor.Target.Name)
	return s, RepairIntentExpectation{Volume: s.h.VolumeID, Gen: s.h.Gen, Cursor: cursor}, page
}

func TestRepairDeleteIntent_Closure(t *testing.T) {
	ctx := context.Background()
	for _, row := range []struct {
		name  string
		setup func(*chainStore, *RepairIntentExpectation, ListPage)
		want  error
	}{
		{"missing", func(*chainStore, *RepairIntentExpectation, ListPage) {}, nil},
		{"readable", func(s *chainStore, _ *RepairIntentExpectation, p ListPage) {
			raw, err := p.Encode()
			if err != nil {
				t.Fatal(err)
			}
			rel, _ := s.h.List.Ref.Path()
			s.put(rel, raw, "page")
		}, ErrRepairPagePresent},
		{"wrong cursor", func(_ *chainStore, e *RepairIntentExpectation, _ ListPage) {
			e.Cursor.Target = &SnapshotTarget{Name: e.Cursor.Target.Name, Gen: e.Cursor.Target.Gen + 1}
		}, ErrPrecondition},
		{"busy", func(s *chainStore, _ *RepairIntentExpectation, _ ListPage) {
			s.h.Activity = Activity{Kind: ActSnap, Session: "new"}
		}, ErrBusy},
	} {
		t.Run(row.name, func(t *testing.T) {
			s, expected, page := repairFixture(t)
			row.setup(s, &expected, page)
			before := s.h.clone()
			_, err := RunRepairDeleteIntent(ctx, s, expected, func(error) bool { return false })
			if !errors.Is(err, row.want) {
				t.Fatalf("repair: %v, want %v", err, row.want)
			}
			if row.want == nil {
				before.Gen++
				before.List = nil
			}
			gotBytes, gotErr := s.h.Encode()
			wantBytes, wantErr := before.Encode()
			if gotErr != nil || wantErr != nil || !bytes.Equal(gotBytes, wantBytes) || s.h.Gen != before.Gen || len(s.writes) != 0 {
				t.Fatalf("unexpected repair effects: HEAD=%+v object writes=%v", s.h, s.writes)
			}
		})
	}
}

type repairTestCAS struct {
	*chainStore
	apply bool
}

func (s repairTestCAS) UpdateHead(ctx context.Context, gen uint64, next Head, cause HeadWriteCause) error {
	if s.apply {
		if err := s.chainStore.UpdateHead(ctx, gen, next, cause); err != nil {
			return err
		}
	}
	return context.DeadlineExceeded
}

func TestRunRepairDeleteIntent_InterruptAtEveryStep(t *testing.T) {
	ctx := context.Background()
	for _, landed := range []bool{false, true} {
		s, expected, _ := repairFixture(t)
		st := repairTestCAS{s, landed}
		missing := func(error) bool { return false }
		if _, err := RunRepairDeleteIntent(ctx, st, expected, missing); !errors.Is(err, ErrRepairOutcomeUnknown) {
			t.Fatalf("landed=%v returned %v", landed, err)
		}
		if landed {
			// New intent after the lost reply. A replay must not clear it.
			s.h.Gen++
			s.h.List = expected.Cursor.clone()
			s.h.List.Target.Gen++
			if _, err := RunRepairDeleteIntent(ctx, s, expected, missing); !errors.Is(err, ErrPrecondition) || s.h.List == nil {
				t.Fatalf("replay over newer intent: %v", err)
			}
		} else if _, err := RunRepairDeleteIntent(ctx, s, expected, missing); err != nil || s.h.List != nil {
			t.Fatalf("replay over original intent: %v", err)
		}
	}
}
