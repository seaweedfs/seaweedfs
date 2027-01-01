package filer

import (
	"context"
	"fmt"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

// FindMountedRemoteMapping returns the mount point covering dir and its remote
// location. Matches on path components so a sibling name sharing a prefix does
// not collide, and the longest mount wins when mounts nest.
func FindMountedRemoteMapping(mappings *remote_pb.RemoteStorageMapping, dir string) (localMountedDir string, remoteStorageMountedLocation *remote_pb.RemoteStorageLocation, err error) {
	for k, loc := range mappings.Mappings {
		if (dir == k || strings.HasPrefix(dir, strings.TrimSuffix(k, "/")+"/")) && len(k) > len(localMountedDir) {
			localMountedDir, remoteStorageMountedLocation = k, loc
		}
	}
	if localMountedDir == "" {
		return "", nil, fmt.Errorf("%s is not mounted", dir)
	}
	return
}

func ReadMountMappings(grpcDialOption grpc.DialOption, filerAddress pb.ServerAddress, tokenSource ...security.FilerTokenSource) (mappings *remote_pb.RemoteStorageMapping, readErr error) {
	var oldContent []byte
	if readErr = pb.WithGrpcFilerClient(false, 0, filerAddress, grpcDialOption, firstTokenSource(tokenSource), func(client filer_pb.SeaweedFilerClient) error {
		oldContent, readErr = ReadInsideFiler(context.Background(), client, DirectoryEtcRemote, REMOTE_STORAGE_MOUNT_FILE)
		return readErr
	}); readErr != nil {
		if readErr != filer_pb.ErrNotFound {
			return nil, fmt.Errorf("read existing mapping: %w", readErr)
		}
		oldContent = nil
	}
	mappings, readErr = UnmarshalRemoteStorageMappings(oldContent)
	if readErr != nil {
		return nil, fmt.Errorf("unmarshal mappings: %w", readErr)
	}

	return
}

func firstTokenSource(sources []security.FilerTokenSource) security.FilerTokenSource {
	if len(sources) == 0 {
		return nil
	}
	return sources[0]
}

// InsertMountMapping mounts dir at remoteStorageLocation. Mounted over itself, as
// to change a setting, it is as old as it was.
func InsertMountMapping(filerClient filer_pb.FilerClient, dir string, remoteStorageLocation *remote_pb.RemoteStorageLocation) error {
	return UpdateMountMapping(filerClient, dir, func(mounted *remote_pb.RemoteStorageLocation) *remote_pb.RemoteStorageLocation {
		location := proto.Clone(remoteStorageLocation).(*remote_pb.RemoteStorageLocation)
		if IsSameRemoteLocation(mounted, location) {
			location.MountedAtNs = mounted.MountedAtNs
		}
		return location
	})
}

// DeleteMountMapping unmounts dir if it is still mounted at location, and reports
// whether it was.
func DeleteMountMapping(filerClient filer_pb.FilerClient, dir string, location *remote_pb.RemoteStorageLocation) (unmounted bool, err error) {
	err = UpdateMountMapping(filerClient, dir, func(mounted *remote_pb.RemoteStorageLocation) *remote_pb.RemoteStorageLocation {
		if unmounted = IsSameRemoteLocation(mounted, location); unmounted {
			return nil
		}
		return mounted
	})
	return unmounted && err == nil, err
}

// UpdateMountMapping mounts dir where update says, given where it is mounted now;
// nil is for not mounted. It starts over when somebody else saved the mount table
// in between, so update can run more than once.
func UpdateMountMapping(filerClient filer_pb.FilerClient, dir string, update func(mounted *remote_pb.RemoteStorageLocation) *remote_pb.RemoteStorageLocation) error {
	err := filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		return UpdateInsideFiler(context.Background(), client, DirectoryEtcRemote, REMOTE_STORAGE_MOUNT_FILE, func(content []byte) ([]byte, error) {
			mappings, err := UnmarshalRemoteStorageMappings(content)
			if err != nil {
				return nil, fmt.Errorf("unmarshal mappings: %w", err)
			}
			mounted := mappings.Mappings[dir]
			location := update(proto.Clone(mounted).(*remote_pb.RemoteStorageLocation))
			if proto.Equal(mounted, location) {
				return nil, nil
			}
			if location == nil {
				delete(mappings.Mappings, dir)
			} else {
				mappings.Mappings[dir] = location
			}
			return proto.Marshal(mappings)
		})
	})
	if err != nil {
		return fmt.Errorf("save the mount of %s: %w", dir, err)
	}
	return nil
}

// IsSameRemoteLocation reports whether two mounts are of the same place, whatever
// their settings.
func IsSameRemoteLocation(a, b *remote_pb.RemoteStorageLocation) bool {
	return a != nil && b != nil && a.Name == b.Name && a.Bucket == b.Bucket && a.Path == b.Path
}
