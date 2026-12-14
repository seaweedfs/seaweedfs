package durable_test

import (
	"bytes"
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
)

// A host without ACRE needs no retry when attachment becomes ready inside the
// existing allowance: its original command remains held before storage I/O.
func TestNVMeWithoutACREHoldsWriteThroughAttachReadiness(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, b, _, publishReady := pendingTakeoverReadWithRelease(t, -1)
		waiting := make(chan struct{}, 1)
		durable.SetTestBeforeAttachWait(b, func() {
			select {
			case waiting <- struct{}{}:
			default:
			}
		})
		handler := nvme.NewIOHandler(nvme.HandlerConfig{Backend: b, BlockSize: 4096})
		payload := block(0x76)
		done := make(chan nvme.IOResult, 1)
		go func() {
			done <- handler.Handle(context.Background(), nvme.IOCommand{
				Opcode: 0x01, NSID: 1, SLBA: 33, NLB: 1, Data: payload,
			})
		}()
		<-waiting
		synctest.Wait()
		time.Sleep(2 * time.Second)
		synctest.Wait()
		select {
		case result := <-done:
			t.Fatalf("command completed before readiness: %+v", result)
		default:
		}
		publishReady()
		synctest.Wait()
		if result := <-done; result.AsError() != nil {
			t.Fatalf("held command failed instead of completing: %+v", result)
		}
		got := make([]byte, len(payload))
		if n, err := b.Read(context.Background(), 33*4096, got); err != nil || n != len(got) || !bytes.Equal(got, payload) {
			t.Fatalf("held write readback n=%d err=%v exact=%t", n, err, bytes.Equal(got, payload))
		}
	})
}
