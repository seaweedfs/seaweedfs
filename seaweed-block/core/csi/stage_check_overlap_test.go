package csi

import (
	"context"
	"strings"
	"testing"
	"time"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
)

// While a stage is inside its (slow) filesystem check, it holds the volume:
// a retried stage and an unstage of the same volume wait and give up at
// their own deadlines without touching the device or its paths; the first
// stage then finishes once.
func TestStageInItsCheckHoldsTheVolumeAgainstRetryAndUnstage(t *testing.T) {
	mi, mm := newMockISCSIUtil(), newMockMountUtil()
	entered, release := make(chan struct{}), make(chan struct{})
	first := true
	mm.formatAndMountHook = func(context.Context) {
		if first {
			first = false
			close(entered)
			<-release
		}
	}
	ns := newTestNode(mi, mm)
	staging := t.TempDir()
	req := &csipb.NodeStageVolumeRequest{
		VolumeId: "v1", StagingTargetPath: staging, VolumeCapability: testVolumeCapability(),
		PublishContext: map[string]string{"protocol": "iscsi", "iscsiAddr": "127.0.0.1:3260", "iqn": "iqn.2026-05.example.v3:v1-r1"},
	}
	done := make(chan error, 1)
	go func() {
		_, err := ns.NodeStageVolume(context.Background(), req)
		done <- err
	}()
	<-entered
	before := len(mm.calls) + len(mi.calls)

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	_, err := ns.NodeStageVolume(ctx, req)
	cancel()
	if err == nil {
		t.Fatal("a retried stage ran while the first was inside its check")
	}
	ctx, cancel = context.WithTimeout(context.Background(), 100*time.Millisecond)
	_, err = ns.NodeUnstageVolume(ctx, &csipb.NodeUnstageVolumeRequest{VolumeId: "v1", StagingTargetPath: staging})
	cancel()
	if err == nil {
		t.Fatal("an unstage ran while a stage was inside its check")
	}
	if got := len(mm.calls) + len(mi.calls); got != before {
		t.Fatalf("the waiting calls touched the volume: %d new calls (%v %v)", got-before, mm.calls, mi.calls)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("the first stage: %v", err)
	}
	n := 0
	for _, c := range mm.calls {
		if strings.HasPrefix(c, "formatandmount:") {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("formatandmount ran %d times; want once", n)
	}
}
