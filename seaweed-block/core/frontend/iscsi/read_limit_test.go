package iscsi_test

import (
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/iscsi"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
)

func TestReadAboveTheLimitIsRefused(t *testing.T) {
	const limit = 32 << 20
	rec := testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"})
	h := iscsi.NewSCSIHandler(iscsi.HandlerConfig{Backend: rec, VolumeSize: 1 << 40})

	r := h.HandleCommand(t.Context(), read16CDB(0, limit/iscsi.DefaultBlockSize+1), nil)
	if r.Status != iscsi.StatusCheckCondition || r.SenseKey != iscsi.SenseIllegalRequest || r.ASC != iscsi.ASCInvalidFieldInCDB {
		t.Errorf("READ of 32 MiB and one block: status=0x%02x sense=0x%02x/0x%02x want CHECK CONDITION, ILLEGAL REQUEST, INVALID FIELD IN CDB",
			r.Status, r.SenseKey, r.ASC)
	}
	if n := rec.ReadCount(); n != 0 {
		t.Errorf("the refused READ reached the backend %d times", n)
	}

	if r := h.HandleCommand(t.Context(), read16CDB(0, limit/iscsi.DefaultBlockSize), nil); r.Status != iscsi.StatusGood || len(r.Data) != limit {
		t.Errorf("READ of 32 MiB: status=0x%02x with %d bytes, want GOOD with all of them", r.Status, len(r.Data))
	}
}
