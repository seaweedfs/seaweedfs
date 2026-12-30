package csi

import (
	"context"
	"errors"
	"os"
	"slices"
	"testing"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// usageMountUtil has a filesystem with the given figures at every path.
type usageMountUtil struct {
	*mockMountUtil
	usage    FilesystemUsage
	usageErr error
	onRead   func() // runs while the figures are read
}

func (m *usageMountUtil) FilesystemUsage(context.Context, string) (FilesystemUsage, error) {
	if m.onRead != nil {
		m.onRead()
	}
	return m.usage, m.usageErr
}

func (m *mockMountUtil) FilesystemUsage(context.Context, string) (FilesystemUsage, error) {
	return FilesystemUsage{}, errors.New("this test has no filesystem to read")
}

func TestTheNodeSaysItReportsVolumeStats(t *testing.T) {
	resp, err := newTestNode(newMockISCSIUtil(), newMockMountUtil()).NodeGetCapabilities(context.Background(), &csipb.NodeGetCapabilitiesRequest{})
	if err != nil {
		t.Fatal(err)
	}
	var caps []csipb.NodeServiceCapability_RPC_Type
	for _, c := range resp.GetCapabilities() {
		caps = append(caps, c.GetRpc().GetType())
	}
	want := []csipb.NodeServiceCapability_RPC_Type{
		csipb.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME, csipb.NodeServiceCapability_RPC_GET_VOLUME_STATS,
	}
	if !slices.Equal(caps, want) {
		t.Fatalf("capabilities %v; want %v", caps, want)
	}
}

func TestVolumeStatsAreTheFiguresOfTheMountedFilesystem(t *testing.T) {
	mm := &usageMountUtil{mockMountUtil: newMockMountUtil(), usage: FilesystemUsage{
		TotalBytes: 1000, UsedBytes: 600, AvailableBytes: 350, TotalInodes: 64, UsedInodes: 11, FreeInodes: 53,
	}}
	mm.mounted["/pods/p1/mount"] = true
	ns := NewNodeServer(NodeConfig{NodeID: "node-a", MountUtil: mm})
	resp, err := ns.NodeGetVolumeStats(context.Background(), &csipb.NodeGetVolumeStatsRequest{VolumeId: "v1", VolumePath: "/pods/p1/mount"})
	if err != nil {
		t.Fatal(err)
	}
	type figures struct{ total, used, available int64 }
	got := map[csipb.VolumeUsage_Unit]figures{}
	for _, u := range resp.GetUsage() {
		got[u.GetUnit()] = figures{u.GetTotal(), u.GetUsed(), u.GetAvailable()}
	}
	if want := (figures{1000, 600, 350}); got[csipb.VolumeUsage_BYTES] != want {
		t.Errorf("bytes %+v; want %+v", got[csipb.VolumeUsage_BYTES], want)
	}
	if want := (figures{64, 11, 53}); got[csipb.VolumeUsage_INODES] != want {
		t.Errorf("inodes %+v; want %+v", got[csipb.VolumeUsage_INODES], want)
	}
}

func TestVolumeStatsNeedTheVolumeMountedAtThePath(t *testing.T) {
	const path = "/pods/p1/mount"
	for _, tc := range []struct {
		name     string
		volumeID string
		path     string
		set      func(*usageMountUtil)
		want     codes.Code
	}{
		{"no volume id", "", path, func(*usageMountUtil) {}, codes.InvalidArgument},
		{"no path", "v1", "", func(*usageMountUtil) {}, codes.InvalidArgument},
		{"the path does not exist", "v1", path, func(m *usageMountUtil) {
			m.usageErr = &os.PathError{Op: "statfs", Path: path, Err: os.ErrNotExist}
		}, codes.NotFound},
		{"the figures cannot be read", "v1", path, func(m *usageMountUtil) { m.usageErr = errors.New("input/output error") }, codes.Internal},
		{"nothing is mounted there", "v1", path, func(m *usageMountUtil) { delete(m.mounted, path) }, codes.NotFound},
		{"unpublished while the figures are read", "v1", path, func(m *usageMountUtil) {
			m.onRead = func() { delete(m.mounted, path) }
		}, codes.NotFound},
		{"the mount table cannot be read", "v1", path, func(m *usageMountUtil) { m.isMountedErr = errors.New("read mountinfo") }, codes.Internal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mm := &usageMountUtil{mockMountUtil: newMockMountUtil(), usage: FilesystemUsage{TotalBytes: 1000}}
			mm.mounted[path] = true
			tc.set(mm)
			ns := NewNodeServer(NodeConfig{NodeID: "node-a", MountUtil: mm})
			resp, err := ns.NodeGetVolumeStats(context.Background(), &csipb.NodeGetVolumeStatsRequest{VolumeId: tc.volumeID, VolumePath: tc.path})
			if status.Code(err) != tc.want {
				t.Fatalf("answer %v, %v; want code %v", resp, err, tc.want)
			}
		})
	}
}
