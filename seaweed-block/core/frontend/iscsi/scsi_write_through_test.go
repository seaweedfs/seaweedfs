package iscsi_test

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/iscsi"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
)

type writeThroughBackend struct{ *testback.RecordingBackend }

func (writeThroughBackend) WriteThrough() bool { return true }

// A volume whose writes are durable once they are answered reports WCE=0. The
// host cannot switch a write cache on.
func TestAVolumeThatWritesThroughHasNoWriteCache(t *testing.T) {
	h := iscsi.NewSCSIHandler(iscsi.HandlerConfig{
		Backend: writeThroughBackend{testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"})},
	})
	for _, page := range []uint8{0x08, 0x3f} {
		r := h.HandleCommand(context.Background(), modeSense6CDB(page, 64), nil)
		if r.AsError() != nil || len(r.Data) < 24 || r.Data[4] != 0x08 {
			t.Fatalf("MODE SENSE page 0x%02x: %v, % x", page, r.AsError(), r.Data)
		}
		if r.Data[6] != 0 {
			t.Errorf("page 0x%02x: the Caching page has the flags 0x%02x; want WCE=0", page, r.Data[6])
		}
	}
	cdb, params := modeSelect6(nil, cachingPage(false))
	if r := h.HandleCommand(context.Background(), cdb, params); r.Status != iscsi.StatusGood {
		t.Errorf("MODE SELECT that keeps WCE=0: status 0x%02x (%s); want Good", r.Status, r.Reason)
	}
	cdb, params = modeSelect6(nil, cachingPage(true))
	if r := h.HandleCommand(context.Background(), cdb, params); r.Status != iscsi.StatusCheckCondition ||
		r.SenseKey != iscsi.SenseIllegalRequest || r.ASC != ascInvalidFieldInParameterList {
		t.Errorf("MODE SELECT that sets WCE: status 0x%02x sense 0x%02x asc 0x%02x; want INVALID FIELD IN PARAMETER LIST", r.Status, r.SenseKey, r.ASC)
	}
}

// Its writes are synced when the backend returns, so a FUA write adds no Sync.
func TestAFUAWriteOfAVolumeThatWritesThroughAddsNoSync(t *testing.T) {
	for _, op := range []uint8{0x2a, 0x8a} {
		b := writeThroughBackend{testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"})}
		h := iscsi.NewSCSIHandler(iscsi.HandlerConfig{Backend: b})
		if r := h.HandleCommand(context.Background(), fuaWriteCDB(op, true), make([]byte, iscsi.DefaultBlockSize)); r.AsError() != nil {
			t.Fatalf("op 0x%02x: %v", op, r.AsError())
		}
		if b.WriteCount() != 1 || b.SyncCount() != 0 {
			t.Errorf("op 0x%02x: %d writes, %d Syncs; want 1 and 0", op, b.WriteCount(), b.SyncCount())
		}
	}
}
