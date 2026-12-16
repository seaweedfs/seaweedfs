package iscsi

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
)

type serialBudgetBackend struct {
	frontend.Backend
	legacy   bool
	deadline time.Time
}

func (b *serialBudgetBackend) Write(ctx context.Context, _ int64, p []byte) (int, error) {
	b.legacy = frontend.UsesLegacyWriteBudget(ctx)
	b.deadline, _ = ctx.Deadline()
	return len(p), nil
}
func (b *serialBudgetBackend) WriteCommandContext(ctx context.Context, _ time.Time) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, 25*time.Second)
}
func TestSerialISCSIWriteKeepsLegacyBudget(t *testing.T) {
	// Budget creation happens after doWrite is called. Freeze time so that
	// scheduling between this timestamp and WithTimeout cannot make the correct
	// four-second budget look longer than four seconds.
	synctest.Test(t, func(t *testing.T) {
		b := &serialBudgetBackend{}
		h := &SCSIHandler{backend: b, blockSize: 4096, volumeSize: 4096}
		start := time.Now()
		r := h.doWrite(context.Background(), 0, 1, make([]byte, 4096), false)
		if r.Status != StatusGood || !b.legacy || b.deadline.IsZero() || b.deadline.After(start.Add(4*time.Second)) {
			t.Fatalf("serial write status=%d legacy=%v deadline=%v", r.Status, b.legacy, b.deadline)
		}
	})
}
