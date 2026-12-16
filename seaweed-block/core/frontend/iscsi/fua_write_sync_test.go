package iscsi_test

import (
	"context"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/iscsi"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
)

// fuaBackend records the order of writes and syncs, and can fail Sync.
type fuaBackend struct {
	*testback.RecordingBackend
	order   []string
	syncErr error
}

func (b *fuaBackend) Write(ctx context.Context, off int64, p []byte) (int, error) {
	b.order = append(b.order, "write")
	return b.RecordingBackend.Write(ctx, off, p)
}

func (b *fuaBackend) Sync(ctx context.Context) error {
	b.order = append(b.order, "sync")
	if b.syncErr != nil {
		return b.syncErr
	}
	return b.RecordingBackend.Sync(ctx)
}

func newFUABackend(syncErr error) *fuaBackend {
	return &fuaBackend{
		RecordingBackend: testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1}),
		syncErr:          syncErr,
	}
}

// fuaWriteCDB builds WRITE(10) or WRITE(16) for one block at LBA 0, with the FUA
// bit (byte 1, bit 3) set or clear.
func fuaWriteCDB(op uint8, fua bool) [16]byte {
	var cdb [16]byte
	cdb[0] = op
	if fua {
		cdb[1] = 0x08
	}
	switch op {
	case 0x2a: // WRITE(10)
		binary.BigEndian.PutUint16(cdb[7:9], 1)
	case 0x8a: // WRITE(16)
		binary.BigEndian.PutUint32(cdb[10:14], 1)
	}
	return cdb
}

// A WRITE with FUA gets GOOD only after a durable Sync of the backend; a
// failed Sync is not GOOD. A WRITE without FUA adds no Sync.
func TestISCSIWriteWithFUASyncsBeforeGood(t *testing.T) {
	for _, op := range []struct {
		name string
		code uint8
	}{{"WRITE_10", 0x2a}, {"WRITE_16", 0x8a}} {
		t.Run(op.name+"/fua", func(t *testing.T) {
			b := newFUABackend(nil)
			h := iscsi.NewSCSIHandler(iscsi.HandlerConfig{Backend: b})
			r := h.HandleCommand(context.Background(), fuaWriteCDB(op.code, true), make([]byte, 4096))
			if r.AsError() != nil {
				t.Fatalf("FUA write: %v; want GOOD", r.AsError())
			}
			if len(b.order) != 2 || b.order[0] != "write" || b.order[1] != "sync" {
				t.Fatalf("FUA write backend calls %q; want [write sync]: GOOD only after a durable Sync", b.order)
			}
		})
		t.Run(op.name+"/fua-sync-fails", func(t *testing.T) {
			b := newFUABackend(errors.New("fsync failed"))
			h := iscsi.NewSCSIHandler(iscsi.HandlerConfig{Backend: b})
			r := h.HandleCommand(context.Background(), fuaWriteCDB(op.code, true), make([]byte, 4096))
			// As SYNCHRONIZE CACHE reports a failed Sync: CHECK CONDITION,
			// MEDIUM ERROR, WRITE ERROR (0x0C/00), after [write sync].
			if r.Status != iscsi.StatusCheckCondition || r.SenseKey != iscsi.SenseMediumError || r.ASC != iscsi.ASCWriteError || r.ASCQ != 0 {
				t.Fatalf("FUA write whose Sync failed: status 0x%02x sense 0x%02x ASC 0x%02x/0x%02x; want CHECK CONDITION, MEDIUM ERROR, WRITE ERROR 0x0C/00", r.Status, r.SenseKey, r.ASC, r.ASCQ)
			}
			if len(b.order) != 2 || b.order[0] != "write" || b.order[1] != "sync" {
				t.Fatalf("FUA write backend calls %q; want [write sync]", b.order)
			}
			sync := newFUABackend(errors.New("fsync failed"))
			sr := iscsi.NewSCSIHandler(iscsi.HandlerConfig{Backend: sync}).HandleCommand(context.Background(), [16]byte{0x35}, nil)
			if sr.Status != r.Status || sr.SenseKey != r.SenseKey || sr.ASC != r.ASC || sr.ASCQ != r.ASCQ {
				t.Fatalf("FUA sync failure sense 0x%02x/0x%02x/0x%02x differs from SYNCHRONIZE CACHE's 0x%02x/0x%02x/0x%02x", r.SenseKey, r.ASC, r.ASCQ, sr.SenseKey, sr.ASC, sr.ASCQ)
			}
		})
		t.Run(op.name+"/no-fua", func(t *testing.T) {
			b := newFUABackend(nil)
			h := iscsi.NewSCSIHandler(iscsi.HandlerConfig{Backend: b})
			r := h.HandleCommand(context.Background(), fuaWriteCDB(op.code, false), make([]byte, 4096))
			if r.AsError() != nil {
				t.Fatalf("plain write: %v; want GOOD", r.AsError())
			}
			if b.SyncCount() != 0 {
				t.Fatalf("a write without FUA synced %d times; want 0", b.SyncCount())
			}
		})
	}
}
