package ublk

import (
	"context"
	"testing"
	"time"
)

type deviceBudgetBackend struct {
	failingBackend
	deadline time.Time
	bounded  bool
}

func (b *deviceBudgetBackend) Write(ctx context.Context, _ int64, p []byte) (int, error) {
	b.deadline, b.bounded = ctx.Deadline()
	return len(p), ctx.Err()
}
func TestDeviceWriteKeepsLegacyBudget(t *testing.T) {
	for _, flags := range []uint32{0, ioFlagFUA} {
		name := "write"
		if flags != 0 {
			name = "fua"
		}
		t.Run(name, func(t *testing.T) {
			b := &deviceBudgetBackend{}
			start := time.Now()
			if got := newTestHandler(b).handle(context.Background(), request{op: ioOpWrite, flags: flags, nrSectors: 8}, make([]byte, 4096)); got != 4096 {
				t.Fatalf("write=%d", got)
			}
			if !b.bounded || !b.deadline.After(start) || b.deadline.After(time.Now().Add(4*time.Second)) {
				t.Fatalf("device write deadline=%v bounded=%v; want legacy four-second budget", b.deadline, b.bounded)
			}
		})
	}
}
