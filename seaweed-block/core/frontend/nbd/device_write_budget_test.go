package nbd

import (
	"bytes"
	"context"
	"github.com/seaweedfs/seaweed-block/core/frontend"
	"io"
	"testing"
	"time"
)

type deviceBudgetBackend struct {
	memoryBackend
	writeCtx context.Context
	syncCtx  context.Context
	onSync   func(context.Context)
}

func (b *deviceBudgetBackend) Write(ctx context.Context, _ int64, p []byte) (int, error) {
	b.writeCtx = ctx
	return len(p), ctx.Err()
}
func (b *deviceBudgetBackend) Sync(ctx context.Context) error {
	b.syncCtx = ctx
	if b.onSync != nil {
		b.onSync(ctx)
	}
	return nil
}

type deviceBudgetValueKey struct{}

func TestDeviceWriteKeepsLegacyBudget(t *testing.T) {
	for _, op := range []string{"write", "fua", "flush"} {
		for _, policy := range []string{"unbounded", "earlier_deadline", "cancel_during_sync"} {
			t.Run(op+"/"+policy, func(t *testing.T) {
				parent := context.WithValue(context.Background(), deviceBudgetValueKey{}, "caller")
				var cancel context.CancelFunc
				if policy == "earlier_deadline" {
					parent, cancel = context.WithTimeout(parent, time.Second)
				} else {
					parent, cancel = context.WithCancel(parent)
				}
				defer cancel()
				b := &deviceBudgetBackend{}
				if policy == "cancel_during_sync" {
					b.onSync = func(ctx context.Context) {
						cancel()
						if ctx.Err() != context.Canceled {
							t.Fatalf("Sync lost caller cancellation: %v", ctx.Err())
						}
					}
				}
				start := time.Now()
				req, reply := new(bytes.Buffer), new(bytes.Buffer)
				command := nbdCmdWrite
				if op == "fua" {
					command |= nbdCmdFUA
				}
				payload := make([]byte, 4096)
				if op == "flush" {
					command = nbdCmdFlush
					payload = nil
				}
				writeRequest(t, req, command, [8]byte{1}, 0, payload)
				writeRequest(t, req, nbdCmdDisc, [8]byte{2}, 0, nil)
				if err := (protocolServer{backend: b, size: 4096}).serve(parent, struct {
					io.Reader
					io.Writer
				}{req, reply}); err != nil {
					t.Fatal(err)
				}
				if op != "flush" {
					if b.writeCtx == nil || !frontend.UsesLegacyWriteBudget(b.writeCtx) {
						t.Fatal("Write lost legacy transport marker")
					}
					deadline, bounded := b.writeCtx.Deadline()
					if !bounded || !deadline.After(start) || deadline.After(time.Now().Add(4*time.Second)) {
						t.Fatalf("Write deadline=%v bounded=%v", deadline, bounded)
					}
					if prior, ok := parent.Deadline(); ok && !deadline.Equal(prior) {
						t.Fatalf("Write lost earlier deadline: %v want %v", deadline, prior)
					}
					if policy != "earlier_deadline" && b.writeCtx.Err() != context.Canceled {
						t.Fatalf("Write context not released: %v", b.writeCtx.Err())
					}
				} else if b.writeCtx != nil {
					t.Fatal("flush called Write")
				}
				if op != "write" {
					if b.syncCtx == nil {
						t.Fatal("Sync not called")
					}
					if frontend.UsesLegacyWriteBudget(b.syncCtx) {
						t.Fatal("Sync inherited Write-only marker")
					}
					got, gotOK := b.syncCtx.Deadline()
					want, wantOK := parent.Deadline()
					if gotOK != wantOK || !got.Equal(want) {
						t.Fatalf("Sync deadline=%v/%v want caller %v/%v", got, gotOK, want, wantOK)
					}
					if b.syncCtx.Value(deviceBudgetValueKey{}) != "caller" {
						t.Fatal("Sync lost caller values")
					}
				} else if b.syncCtx != nil {
					t.Fatal("plain Write called Sync")
				}
			})
		}
	}
}
