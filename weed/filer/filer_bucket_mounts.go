package filer

import (
	"context"
	"fmt"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// ExtEndedMountKey holds where a bucket was mounted, in the event of its
// deletion: the mount table no longer tells. It is set on the event only, like
// ExtKeepRemoteObjectKey.
const ExtEndedMountKey = "Seaweed-X-Ended-Mount"

// EndedMount returns where the bucket of a delete event was mounted, nil if it
// was not.
func EndedMount(oldEntry *filer_pb.Entry) *remote_pb.RemoteStorageLocation {
	content, marked := oldEntry.GetExtended()[ExtEndedMountKey]
	location := &remote_pb.RemoteStorageLocation{}
	if !marked || proto.Unmarshal(content, location) != nil {
		return nil
	}
	return location
}

type endedMountKey struct{}

type endedMount struct {
	bucket   util.FullPath
	location []byte
}

// endBucketMounts takes the mounts on and below a bucket out of the mount table
// and returns the context to delete the bucket with, which leaves the remote
// alone. It comes before the deletion: a bucket created again under the name must
// not find the mount, whatever happens in between.
func (f *Filer) endBucketMounts(ctx context.Context, bucket util.FullPath) (context.Context, error) {
	if f.EndMountsUnder == nil || f.RemoteStorage == nil {
		return ctx, nil
	}
	mounted := false
	for _, dir := range f.RemoteStorage.MountedDirectories() {
		mounted = mounted || isMountUnder(string(dir), string(bucket))
	}
	if !mounted {
		return ctx, nil
	}
	location, err := f.EndMountsUnder(ctx, bucket)
	if err != nil {
		return ctx, fmt.Errorf("unmount %s: %w", bucket, err)
	}
	ctx = WithKeepRemoteObject(ctx)
	if location == nil {
		return ctx, nil
	}
	content, err := proto.Marshal(location)
	if err != nil {
		return ctx, err
	}
	return context.WithValue(ctx, endedMountKey{}, endedMount{bucket, content}), nil
}

// EndMountsUnder takes the mounts on and below dir out of the mount table, and
// returns where dir itself was mounted.
func EndMountsUnder(ctx context.Context, client filer_pb.SeaweedFilerClient, dir string) (location *remote_pb.RemoteStorageLocation, err error) {
	err = UpdateInsideFiler(ctx, client, DirectoryEtcRemote, REMOTE_STORAGE_MOUNT_FILE, func(content []byte) ([]byte, error) {
		location = nil
		mappings, err := UnmarshalRemoteStorageMappings(content)
		if err != nil {
			return nil, err
		}
		ended := false
		for mountDir, mount := range mappings.Mappings {
			if !isMountUnder(mountDir, dir) {
				continue
			}
			if strings.TrimSuffix(mountDir, "/") == dir {
				location = mount
			}
			delete(mappings.Mappings, mountDir)
			ended = true
		}
		if !ended {
			return nil, nil
		}
		return proto.Marshal(mappings)
	})
	return location, err
}

func isMountUnder(mountDir, dir string) bool {
	return strings.HasPrefix(strings.TrimSuffix(mountDir, "/")+"/", dir+"/")
}
