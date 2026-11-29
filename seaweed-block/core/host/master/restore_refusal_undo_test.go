package master

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// A removal that fails answers a retry, not the refusal, and keeps the
// record; the replay removes it. For a foreign snapshot the replay is
// refused again by target creation; for a snapshot gone since, the replay
// stops at the master's own check and settles the record there.
func TestAFailedRecordRemovalIsARetryAndTheReplaySettlesIt(t *testing.T) {
	for _, tc := range []struct {
		name   string
		refuse error
		replay codes.Code
		gone   bool // the snapshot is absent at the replay's check
	}{
		{"foreign snapshot", fmt.Errorf("%w: %q", layout.ErrForeignSource, "s1"), codes.FailedPrecondition, false},
		{"snapshot gone, then absent at the check", fmt.Errorf("%w: %q", layout.ErrNoSnapshot, "s1"), codes.NotFound, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, svc, _ := restoreRefusalMaster(t, tc.refuse)
			prior := undoRestoreRecord
			t.Cleanup(func() { undoRestoreRecord = prior })
			undoRestoreRecord = func(*Host, string) error { return errors.New("fixture: lifecycle store write failed") }
			req := &control.CreateVolumeRequest{VolumeId: "target", SourceVolume: "source", SourceSnapshot: "s1", CreateRequestId: "restore-1"}
			if _, err := svc.CreateVolume(context.Background(), req); status.Code(err) != codes.Unavailable {
				t.Fatalf("failed removal: %v; want Unavailable (retry)", err)
			}
			if rec, ok := h.Lifecycle().Volumes.GetVolume("target"); !ok || rec.StoreReady {
				t.Fatalf("failed removal: record %+v present=%t; want it kept, not ready", rec, ok)
			}
			undoRestoreRecord = prior
			if tc.gone {
				h.cfg.LayoutReadHead = func(_ context.Context, source lifecycle.VolumeSpec) (layout.Head, error) {
					id, _ := layout.ParseVolumeID(source.LayoutID)
					return layout.Head{VolumeID: id, State: layout.StateLive}, nil
				}
			}
			if _, err := svc.CreateVolume(context.Background(), req); status.Code(err) != tc.replay {
				t.Fatalf("replay: %v; want %v", err, tc.replay)
			}
			if rec, ok := h.Lifecycle().Volumes.GetVolume("target"); ok {
				t.Fatalf("replay left the record %+v", rec)
			}
		})
	}
}

