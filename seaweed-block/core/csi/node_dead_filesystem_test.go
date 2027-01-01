package csi

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// shutDownMounts has only filesystems that have shut down: each is still
// mounted, and an lstat of its root says "input/output error".
type shutDownMounts struct{ *mockMountUtil }

func (m shutDownMounts) IsMounted(ctx context.Context, target string) (bool, error) {
	mounted, err := m.mockMountUtil.IsMounted(ctx, target)
	if mounted {
		return true, syscall.EIO
	}
	return mounted, err
}

// An XFS shuts down when its disk fails. A pod that has it can still end, and
// the volume can still leave the node; no other pod gets that mount.
func TestAFilesystemThatHasShutDownIsUnmountedAndNotPublished(t *testing.T) {
	ctx, mm := context.Background(), newMockMountUtil()
	ns := newTestNode(newMockISCSIUtil(), mm)
	ns.mountUtil = shutDownMounts{mm}
	staging, pod, nextPod := t.TempDir(), filepath.Join(t.TempDir(), "mount"), filepath.Join(t.TempDir(), "mount")
	mm.mounted[staging], mm.mounted[pod] = true, true
	mm.mountedTargets = map[string][2]string{staging: {transportISCSI, "iqn.2026-05.example.v3:v1"}}

	if _, err := ns.NodeUnpublishVolume(ctx, &csipb.NodeUnpublishVolumeRequest{VolumeId: "v1", TargetPath: pod}); err != nil {
		t.Errorf("the pod cannot end: %v", err)
	}
	_, err := ns.NodePublishVolume(ctx, &csipb.NodePublishVolumeRequest{VolumeId: "v1", StagingTargetPath: staging, TargetPath: nextPod, VolumeCapability: testVolumeCapability()})
	if status.Code(err) != codes.Internal {
		t.Errorf("publish to the next pod: %v, want Internal", err)
	}
	_, err = ns.NodeStageVolume(ctx, &csipb.NodeStageVolumeRequest{VolumeId: "v1", StagingTargetPath: staging, VolumeCapability: testVolumeCapability()})
	if status.Code(err) != codes.Aborted {
		t.Errorf("stage over it: %v, want Aborted: after Internal kubelet does not unstage the volume", err)
	}
	if _, err := ns.NodeUnstageVolume(ctx, &csipb.NodeUnstageVolumeRequest{VolumeId: "v1", StagingTargetPath: staging}); err != nil {
		t.Errorf("the volume cannot leave the node: %v", err)
	}
	mm.mounted[pod], mm.isMountedErr = true, errors.New("the mount table cannot be read")
	if _, err := ns.NodeUnpublishVolume(ctx, &csipb.NodeUnpublishVolumeRequest{VolumeId: "v1", TargetPath: pod}); status.Code(err) != codes.Internal {
		t.Errorf("unpublish that cannot tell what is mounted: %v, want Internal", err)
	}
	if want := []string{"unmount:" + pod, "mountedtarget:" + staging, "unmount:" + staging}; !slices.Equal(mm.calls, want) {
		t.Errorf("mount calls: %v, want %v", mm.calls, want)
	}
}

// An unstage of the volume drops its session, which a mount at another staging
// path may use. So a stage over a filesystem that has shut down is final when
// that filesystem is another volume's, or may be.
func TestAStageOverADeadFilesystemThatMayBeAnothersIsFinal(t *testing.T) {
	for name, targets := range map[string][2]string{
		"another volume's": {transportISCSI, "iqn.2026-05.example.v3:v2"},
		"unknown":          {},
	} {
		t.Run(name, func(t *testing.T) {
			mm, staging := newMockMountUtil(), t.TempDir()
			mm.mounted[staging] = true
			if targets[0] != "" {
				mm.mountedTargets = map[string][2]string{staging: targets}
			}
			ns := newTestNode(newMockISCSIUtil(), mm)
			ns.mountUtil = shutDownMounts{mm}
			for range 2 {
				_, err := ns.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{VolumeId: "v1", StagingTargetPath: staging, VolumeCapability: testVolumeCapability()})
				if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), syscall.EIO.Error()) {
					t.Fatalf("stage: %v, want FailedPrecondition with the mount's error", err)
				}
			}
		})
	}
}
