package erasure_coding

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/worker_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// A cancelled encode attempt must stop distributing: its in-flight transfer is
// cancelled and no further shard is sent, so it cannot keep writing shards
// while a newer attempt for the same volume runs (#13537).
func TestDistributeEcShardsStopsWhenContextIsCancelled(t *testing.T) {
	for _, tc := range []struct {
		name string
		max  *int
	}{
		{"sequential", intPtr(0)},
		{"parallel", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			files := writeShardFiles(t, "ec00", "ec01", "ec02", "ec03")
			targets := []*worker_pb.TaskTarget{
				{Node: "a:8080", ShardIds: []uint32{0, 1, 2, 3}},
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var sends atomic.Int32
			entered := make(chan struct{}, 8)
			send := func(ctx context.Context, _ uint32, _ string, _ grpc.DialOption, _ string, _ uint32, _, _ string) error {
				sends.Add(1)
				entered <- struct{}{}
				<-ctx.Done() // a stalled transfer
				return ctx.Err()
			}

			done := make(chan error, 1)
			go func() {
				_, err := DistributeEcShards(1, "col", targets, files, nil, nil, &ShardDistributionOptions{
					MaxShardTransfers: tc.max,
					Context:           ctx,
					send:              send,
				})
				done <- err
			}()

			select {
			case <-entered:
			case <-time.After(2 * time.Second):
				t.Fatal("no transfer started")
			}
			cancel()

			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("want context.Canceled, got %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("distribution did not stop after cancellation")
			}
			if n := sends.Load(); n != 1 {
				t.Fatalf("want exactly the one stalled transfer, got %d sends", n)
			}
		})
	}
}

// Mount must not start once the attempt is cancelled.
func TestMountEcShardsContextStopsWhenCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := MountEcShardsContext(ctx, 1, "col", map[string][]string{"127.0.0.1:1": {"ec00"}}, "", grpc.WithTransportCredentials(insecure.NewCredentials()), nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("want context.Canceled, got %v", err)
	}
}
