package chunkstore

import (
	"context"
	"errors"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"testing"
)

type headCountSource interface {
	HeadWrites() map[layout.HeadWriteCause]uint64
}

func readHeadCounts(t *testing.T, s *LayoutStore) map[layout.HeadWriteCause]uint64 {
	t.Helper()
	source, ok := any(s).(headCountSource)
	if !ok {
		t.Fatal("store has no typed HEAD write counters")
	}
	return source.HeadWrites()
}
func TestHeadWriteCountersCountAcknowledgedCensusRowsNotRefusals(t *testing.T) {
	for _, cause := range layout.HeadWriteCauses {
		t.Run(string(cause), func(t *testing.T) {
			s, _ := causeStore(t)
			ctx := context.Background()
			h := layout.Unclaimed(s.id, nil)
			before := readHeadCounts(t, s)
			if cause == layout.CauseTombstone {
				h.State = layout.StateDeleted
				if err := s.CreateDeletedHead(ctx, h, cause); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := s.CreateHead(ctx, h, layout.CauseCreate); err != nil {
					t.Fatal(err)
				}
				if cause != layout.CauseCreate {
					if err := s.UpdateHead(ctx, 1, h, cause); err != nil {
						t.Fatal(err)
					}
				}
			}
			got := readHeadCounts(t, s)
			if got[cause] != before[cause]+1 {
				t.Fatalf("cause %s counts=%v before=%v", cause, got, before)
			}
			if err := s.UpdateHead(ctx, 99, h, cause); err == nil {
				t.Fatal("stale write accepted")
			}
			if after := readHeadCounts(t, s); after[cause] != got[cause] {
				t.Fatalf("refusal counted %v", after)
			}
			got[cause] = 999
			if readHeadCounts(t, s)[cause] == 999 {
				t.Fatal("mutable counter snapshot")
			}
		})
	}
}
func TestHeadWriteCountersShareTheCatalogLifetimeButNotAnotherProcess(t *testing.T) {
	f, b := newFakeFiler(), newFakeBlobs()
	cat, err := NewBCatalog(f, b, "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	id, _ := layout.NewVolumeID()
	ref := VolumeRef{Name: "v", ID: id}
	s, err := cat.Store(ref)
	if err != nil {
		t.Fatal(err)
	}
	other, err := cat.Store(ref)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.CreateHead(context.Background(), layout.Unclaimed(id, nil), layout.CauseCreate); err != nil {
		t.Fatal(err)
	}
	if readHeadCounts(t, other)[layout.CauseCreate] != 1 {
		t.Fatal("new store handle lost process counts")
	}
	freshCat, _ := NewBCatalog(f, b, "/blocks")
	freshStore, _ := freshCat.Store(ref)
	if readHeadCounts(t, freshStore)[layout.CauseCreate] != 0 {
		t.Fatal("another catalog inherited process counts")
	}
}
func TestHeadWriteCountersDoNotCallAnUnknownAnswerAcknowledged(t *testing.T) {
	for _, applied := range []bool{false, true} {
		s, _ := causeStore(t)
		fault := errors.New("answer lost")
		s.f = lostHeadReplyFiler{Filer: s.f, applied: applied, fault: fault}
		if err := s.CreateHead(context.Background(), layout.Unclaimed(s.id, nil), layout.CauseCreate); !errors.Is(err, fault) {
			t.Fatal(err)
		}
		if readHeadCounts(t, s)[layout.CauseCreate] != 0 {
			t.Fatal("unknown answer counted as acknowledged")
		}
	}
}
