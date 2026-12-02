package nbd

import (
	"bytes"
	"context"
	"io"
	"testing"
	"time"
)

type deviceBudgetBackend struct {
	memoryBackend
	deadline time.Time
	bounded  bool
}

func (b *deviceBudgetBackend) Write(ctx context.Context, _ int64, p []byte) (int, error) {
	b.deadline, b.bounded = ctx.Deadline()
	return len(p), ctx.Err()
}
func TestDeviceWriteKeepsLegacyBudget(t *testing.T) {
	for _, cmd := range []uint32{nbdCmdWrite, nbdCmdWrite | nbdCmdFUA} {
		name := "write"
		if cmd&nbdCmdFUA != 0 {
			name = "fua"
		}
		t.Run(name, func(t *testing.T) {
			b := &deviceBudgetBackend{}
			req, reply := new(bytes.Buffer), new(bytes.Buffer)
			writeRequest(t, req, cmd, [8]byte{1}, 0, make([]byte, 4096))
			writeRequest(t, req, nbdCmdDisc, [8]byte{2}, 0, nil)
			start := time.Now()
			if err := (protocolServer{backend: b, size: 4096}).serve(context.Background(), struct {
				io.Reader
				io.Writer
			}{req, reply}); err != nil {
				t.Fatal(err)
			}
			if !b.bounded || !b.deadline.After(start) || b.deadline.After(time.Now().Add(4*time.Second)) {
				t.Fatalf("device write deadline=%v bounded=%v; want legacy four-second budget", b.deadline, b.bounded)
			}
		})
	}
}
