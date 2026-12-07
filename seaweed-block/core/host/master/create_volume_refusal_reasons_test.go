package master

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/lifecycleclient"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// lifecycleMaster is a started master with a lifecycle store and the product
// loop on.
func lifecycleMaster(t *testing.T) *Host {
	h, err := New(Config{AuthorityStoreDir: t.TempDir(), LifecycleStoreDir: t.TempDir(), Listen: "127.0.0.1:0", LifecycleProductLoop: true})
	if err != nil {
		t.Fatal(err)
	}
	h.Start()
	t.Cleanup(func() { closeTestMaster(t, h) })
	return h
}

// Each of CreateVolume's FailedPrecondition refusals carries its typed reason
// (an ErrorInfo in the seaweed-block domain), so a client decides by the
// reason, never by the message text. Asserted by code and reason only.
func TestCreateVolumeRefusalsCarryTypedReasons(t *testing.T) {
	for _, c := range []struct {
		name   string
		host   func(t *testing.T) *Host
		req    *control.CreateVolumeRequest
		reason string
	}{
		{
			name: "no lifecycle store",
			host: func(t *testing.T) *Host {
				h, err := New(Config{AuthorityStoreDir: t.TempDir(), Listen: "127.0.0.1:0"})
				if err != nil {
					t.Fatal(err)
				}
				h.Start()
				t.Cleanup(func() { closeTestMaster(t, h) })
				return h
			},
			req:    &control.CreateVolumeRequest{VolumeId: "v", SizeBytes: 1 << 20, ReplicationFactor: 1},
			reason: lifecycleclient.ReasonLifecycleStoreNotConfigured,
		},
		{
			name: "a reserved id",
			host: func(t *testing.T) *Host {
				h, err := New(Config{AuthorityStoreDir: t.TempDir(), LifecycleStoreDir: t.TempDir(), Listen: "127.0.0.1:0", LifecycleProductLoop: true})
				if err != nil {
					t.Fatal(err)
				}
				h.Start()
				t.Cleanup(func() { closeTestMaster(t, h) })
				if _, err := h.Lifecycle().Deletions.Admit("gone", "delete-gone"); err != nil {
					t.Fatal(err)
				}
				return h
			},
			req:    &control.CreateVolumeRequest{VolumeId: "gone", SizeBytes: 1 << 20, ReplicationFactor: 1},
			reason: lifecycleclient.ReasonVolumeIDReserved,
		},
		{
			name: "a replicated volume with the product loop off",
			host: func(t *testing.T) *Host {
				h, err := New(Config{AuthorityStoreDir: t.TempDir(), LifecycleStoreDir: t.TempDir(), Listen: "127.0.0.1:0", LifecycleProductLoop: false})
				if err != nil {
					t.Fatal(err)
				}
				h.Start()
				t.Cleanup(func() { closeTestMaster(t, h) })
				return h
			},
			req:    &control.CreateVolumeRequest{VolumeId: "v-rf3", SizeBytes: 1 << 20, ReplicationFactor: 3},
			reason: lifecycleclient.ReasonReplicatedNeedsProductLoop,
		},
		{
			name: "a replication factor other than the master's slot count",
			host: func(t *testing.T) *Host {
				h := newBootGraceMaster(t, Config{LifecycleProductLoop: true})
				t.Cleanup(func() { closeTestMaster(t, h) })
				return h
			},
			req:    &control.CreateVolumeRequest{VolumeId: "v-rf2", SizeBytes: 1 << 20, ReplicationFactor: 2},
			reason: lifecycleclient.ReasonReplicationFactorMismatch,
		},
		{
			name:   "a restore from a source that is not store-ready",
			host:   lifecycleMaster,
			req:    &control.CreateVolumeRequest{VolumeId: "t", SourceVolume: "src", SourceSnapshot: "s1", CreateRequestId: "restore-t"},
			reason: lifecycleclient.ReasonRestoreSourceNotReady,
		},
		{
			name: "a restore from a replicated source",
			host: func(t *testing.T) *Host {
				h := lifecycleMaster(t)
				rec, err := h.Lifecycle().Volumes.CreateVolume(lifecycle.VolumeSpec{VolumeID: "src", SizeBytes: 1 << 20, BlockSize: 4096, ChunkBytes: 4 << 20, ReplicationFactor: 3})
				if err != nil {
					t.Fatal(err)
				}
				if _, err := h.Lifecycle().Volumes.MarkStoreReady("src", rec.Spec.LayoutID); err != nil {
					t.Fatal(err)
				}
				return h
			},
			req:    &control.CreateVolumeRequest{VolumeId: "t", SourceVolume: "src", SourceSnapshot: "s1", CreateRequestId: "restore-t"},
			reason: lifecycleclient.ReasonRestoreReplicatedUnsupported,
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := c.host(t)
			_, err := newServices(h).CreateVolume(context.Background(), c.req)
			if status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("code %v (%v); want FailedPrecondition", status.Code(err), err)
			}
			if got := lifecycleclient.Reason(err); got != c.reason {
				t.Fatalf("reason %q; want %q", got, c.reason)
			}
		})
	}
}
