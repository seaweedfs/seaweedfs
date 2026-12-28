package filersink

import (
	"bytes"
	"context"
	"crypto/md5"
	"errors"
	"fmt"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// roots returns the directories the sink copies from and to.
func (fs *FilerSink) roots() (sourceRoot, targetRoot string) {
	targetRoot = strings.TrimSuffix(fs.dir, "/")
	if fs.filerSource == nil {
		return targetRoot, targetRoot
	}
	return strings.TrimSuffix(fs.filerSource.Dir, "/"), targetRoot
}

// targetLinkId returns the link id a source file has on the target. A copy in
// another directory is another file, also on the same cluster, so its id
// differs by the hashes of both directories: the sync back undoes that. The
// dated copies of an incremental sink are not linked.
func (fs *FilerSink) targetLinkId(linkId []byte) []byte {
	if len(linkId) == 0 || fs.isIncremental {
		return nil
	}
	sourceRoot, targetRoot := fs.roots()
	if sourceRoot == targetRoot || !filer.IsHardLinkId(linkId) {
		return linkId
	}
	from, to := md5.Sum([]byte(sourceRoot)), md5.Sum([]byte(targetRoot))
	id := bytes.Clone(linkId)
	for i := range from {
		id[i] ^= from[i] ^ to[i]
	}
	return id
}

// sameLink reports whether existing is a name of the file entry is one of on
// the source, or neither has a link. Syncs used to store the source's own id.
func (fs *FilerSink) sameLink(existing, entry *filer_pb.Entry) bool {
	return bytes.Equal(existing.GetHardLinkId(), fs.targetLinkId(entry.GetHardLinkId())) ||
		len(entry.GetHardLinkId()) > 0 && bytes.Equal(existing.GetHardLinkId(), entry.GetHardLinkId())
}

// lockLink keeps two names of one file from being copied at the same time.
func (fs *FilerSink) lockLink(entry *filer_pb.Entry) (unlock func()) {
	id := string(entry.GetHardLinkId())
	if id == "" {
		return func() {}
	}
	lock := fs.linkLocks.AcquireLock("replicate", id, util.ExclusiveLock)
	return func() { fs.linkLocks.ReleaseLock(id, lock) }
}

// linkName makes key a name of the target's hard-linked file linkId and returns
// it as stored. existing is what key holds now, isFile whether that is the file
// to link. It returns nil when the target has no such file yet and existing
// cannot become it.
func (fs *FilerSink) linkName(client filer_pb.SeaweedFilerClient, key string, existing *filer_pb.Entry, isFile bool, linkId []byte, signatures []int32) (*filer_pb.Entry, error) {
	resp, err := client.KvGet(context.Background(), &filer_pb.KvGetRequest{Key: linkId})
	if err == nil && resp.Error != "" {
		err = errors.New(resp.Error)
	}
	if err != nil {
		return nil, fmt.Errorf("read hard link %x: %w", linkId, err)
	}

	dir, name := util.FullPath(key).DirAndName()
	var linked *filer_pb.Entry
	if len(resp.Value) > 0 {
		record := &filer.Entry{FullPath: util.FullPath(key)}
		if err := record.DecodeAttributesAndChunks(resp.Value); err != nil {
			return nil, fmt.Errorf("decode hard link %x: %w", linkId, err)
		}
		linked = record.ToProtoEntry()
	} else if existing != nil && isFile && len(existing.HardLinkId) == 0 {
		linked = proto.Clone(existing).(*filer_pb.Entry)
		linked.HardLinkCounter = 0
	} else {
		return nil, nil
	}
	linked.Name, linked.HardLinkId = name, linkId
	linked.HardLinkCounter++

	if existing == nil {
		// exclusive, so that the filer adds the name to the file as it is by then
		err = filer_pb.CreateEntry(context.Background(), client, &filer_pb.CreateEntryRequest{
			Directory: dir, Entry: linked, OExcl: true, IsFromOtherCluster: true, Signatures: signatures,
		})
	} else {
		_, err = client.UpdateEntry(context.Background(), &filer_pb.UpdateEntryRequest{
			Directory: dir, Entry: linked, IsFromOtherCluster: true, Signatures: signatures,
		})
	}
	if err != nil {
		return nil, fmt.Errorf("link %s to %x: %w", key, linkId, err)
	}
	return linked, nil
}

// isLinkRefused reports that the target does not link files across buckets.
func isLinkRefused(err error) bool {
	return status.Code(err) == codes.PermissionDenied
}

// supersededBy is sourceVersion for an event about to be applied. A write of a
// hard-linked file is sent under one name: when that name is gone or another
// file by now, the write still counts for the other names. nameReused reports
// that, and the target may hold that other file at the name already.
func (fs *FilerSink) supersededBy(targetPath string, entry *filer_pb.Entry) (live *filer_pb.Entry, movedOn, nameReused bool) {
	live, movedOn = fs.sourceVersion(targetPath, entry)
	if movedOn && len(entry.HardLinkId) > 0 && !bytes.Equal(live.GetHardLinkId(), entry.HardLinkId) {
		glog.V(1).Infof("%s is not hard link %x any more, applying its write", targetPath, entry.HardLinkId)
		return nil, false, true
	}
	return live, movedOn, false
}

// targetAttributes returns entry's attributes with the inode number key gets on
// the target. A file that is there, existing, keeps the number it shows. A new
// one takes the source's in a copy at the same path; elsewhere, where both may
// be in one mount, the target filer numbers it.
func (fs *FilerSink) targetAttributes(key string, existing, entry *filer_pb.Entry) *filer_pb.FuseAttributes {
	if entry.GetAttributes() == nil {
		return nil
	}
	dir, _ := util.FullPath(key).DirAndName()
	attributes := proto.Clone(entry.Attributes).(*filer_pb.FuseAttributes)
	sourceRoot, targetRoot := fs.roots()
	switch {
	case existing != nil:
		attributes.Inode = filer.FromPbEntry(dir, existing).ShownInode()
	case fs.isIncremental || sourceRoot != targetRoot:
		attributes.Inode = 0
	default:
		attributes.Inode = filer.FromPbEntry(dir, entry).ShownInode()
	}
	return attributes
}
