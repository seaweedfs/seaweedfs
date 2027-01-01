package filer

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

// ErrNotMounted reports a path that no remote mount covers.
var ErrNotMounted = errors.New("not mounted")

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
		return "", nil, fmt.Errorf("%s is %w", dir, ErrNotMounted)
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
	return UpdateMountMappings(filerClient, func(mounts map[string]*remote_pb.RemoteStorageLocation) error {
		location := proto.Clone(remoteStorageLocation).(*remote_pb.RemoteStorageLocation)
		if IsSameRemoteLocation(mounts[dir], location) {
			location.MountedAtNs = mounts[dir].MountedAtNs
		}
		mounts[dir] = location
		return nil
	})
}

// DeleteMountMapping unmounts dir if it is still mounted at location, and reports
// whether it was.
func DeleteMountMapping(filerClient filer_pb.FilerClient, dir string, location *remote_pb.RemoteStorageLocation) (unmounted bool, err error) {
	err = UpdateMountMappings(filerClient, func(mounts map[string]*remote_pb.RemoteStorageLocation) error {
		if unmounted = IsSameRemoteLocation(mounts[dir], location); unmounted {
			delete(mounts, dir)
		}
		return nil
	})
	return unmounted && err == nil, err
}

// UpdateMountMappings saves what update makes of the mounts. It starts over when
// somebody else saved the mount table in between, so update can run more than
// once. An error of update is returned as it is, and nothing is saved.
func UpdateMountMappings(filerClient filer_pb.FilerClient, update func(mounts map[string]*remote_pb.RemoteStorageLocation) error) error {
	return filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		return UpdateInsideFiler(context.Background(), client, DirectoryEtcRemote, REMOTE_STORAGE_MOUNT_FILE, func(content []byte) ([]byte, error) {
			mappings, err := UnmarshalRemoteStorageMappings(content)
			if err != nil {
				return nil, fmt.Errorf("unmarshal mappings: %w", err)
			}
			before := proto.Clone(mappings)
			if err := update(mappings.Mappings); err != nil {
				return nil, err
			}
			if proto.Equal(before, mappings) {
				return nil, nil
			}
			return proto.Marshal(mappings)
		})
	})
}

// IsSameRemoteLocation reports whether two mounts are of the same place, whatever
// their settings.
func IsSameRemoteLocation(a, b *remote_pb.RemoteStorageLocation) bool {
	return a != nil && b != nil && a.Name == b.Name && a.Bucket == b.Bucket && a.Path == b.Path
}
