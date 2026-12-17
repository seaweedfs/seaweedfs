package main

import (
	"errors"
	"fmt"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/host/volume"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// The admission table (decideStoreAdmission's comment), row by row: only an
// explicit listed-and-creating (or replicated) answer may create; an ended
// volume must find its store (its recorded id when there is one); an error
// or a timeout is never "creating"; an older master keeps a present store
// opening (never re-created) and refuses an empty state directory.
func TestStoreAdmissionCreatesOnlyOnAnExplicitCreatingAnswer(t *testing.T) {
	id := storage.StoreID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	ended := &control.GetReplicaStoreResponse{Listed: true, CreationEnded: true, StoreId: id[:]}
	endedNoID := &control.GetReplicaStoreResponse{Listed: true, CreationEnded: true}
	creating := &control.GetReplicaStoreResponse{Listed: true}
	replicated := &control.GetReplicaStoreResponse{Listed: true, CreationEnded: true, Replicated: true}
	unlisted := &control.GetReplicaStoreResponse{}
	older := status.Error(codes.Unimplemented, "unknown method")
	unreachable := fmt.Errorf("%w: %w", volume.ErrMasterUnreachable, status.Error(codes.Unavailable, "connection refused"))
	for _, tc := range []struct {
		name       string
		rec        *control.GetReplicaStoreResponse
		err        error
		exists     bool
		want       storeAdmission
		wantReason string // "" = admitted
		wantCode   int
	}{
		{"creating, empty", creating, nil, false, storeAdmission{}, "", 0},
		{"creating, present", creating, nil, true, storeAdmission{}, "", 0},
		{"replicated, empty", replicated, nil, false, storeAdmission{}, "", 0},
		{"ended, present", ended, nil, true, storeAdmission{mustExist: true, id: id}, "", 0},
		{"ended, empty", ended, nil, false, storeAdmission{}, "store_lost", exitWorkspaceSuperseded},
		{"ended, no recorded id, present", endedNoID, nil, true, storeAdmission{mustExist: true}, "", 0},
		{"ended, no recorded id, empty", endedNoID, nil, false, storeAdmission{}, "store_lost", exitWorkspaceSuperseded},
		{"unlisted, present", unlisted, nil, true, storeAdmission{mustExist: true}, "", 0},
		{"unlisted, empty", unlisted, nil, false, storeAdmission{}, "volume_not_listed", exitWorkspaceRetry},
		{"older master, present", nil, older, true, storeAdmission{mustExist: true}, "", 0},
		{"older master, empty", nil, older, false, storeAdmission{}, "master_too_old", exitWorkspaceRetry},
		{"unreachable, empty", nil, unreachable, false, storeAdmission{}, "master_unreachable", exitWorkspaceRetry},
		{"unreachable, present", nil, unreachable, true, storeAdmission{}, "master_unreachable", exitWorkspaceRetry},
		{"unreadable record, present", nil, status.Error(codes.Unavailable, "invalid recorded store id"), true, storeAdmission{}, "store_record_unreadable", exitWorkspaceRetry},
		{"timeout, present", nil, status.Error(codes.DeadlineExceeded, "deadline"), true, storeAdmission{}, "store_record_unreadable", exitWorkspaceRetry},
		{"plain error, empty", nil, errors.New("boom"), false, storeAdmission{}, "store_record_unreadable", exitWorkspaceRetry},
	} {
		got, refuse := decideStoreAdmission(tc.rec, tc.err, tc.exists)
		if tc.wantReason == "" {
			if refuse != nil || got != tc.want {
				t.Fatalf("%s: admission %+v refuse %+v, want admitted %+v", tc.name, got, refuse, tc.want)
			}
			continue
		}
		if refuse == nil || refuse.reason != tc.wantReason || refuse.code != tc.wantCode {
			t.Fatalf("%s: refuse %+v, want %s (exit %d)", tc.name, refuse, tc.wantReason, tc.wantCode)
		}
	}
}
