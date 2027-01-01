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

// linkedFile returns the shared record of a hard-linked file as an entry at
// path, or nil when the filer has no such file.
func linkedFile(client filer_pb.SeaweedFilerClient, path util.FullPath, linkId []byte) (*filer_pb.Entry, error) {
	ctx, cancel := context.WithTimeout(context.Background(), sourceLookupTimeout)
	defer cancel()
	resp, err := client.KvGet(ctx, &filer_pb.KvGetRequest{Key: linkId})
	if err == nil && resp.Error != "" {
		err = errors.New(resp.Error)
	}
	if err != nil {
		return nil, fmt.Errorf("read hard link %x: %w", linkId, err)
	}
	if len(resp.Value) == 0 {
		return nil, nil
	}
	record := &filer.Entry{FullPath: path}
	if err := record.DecodeAttributesAndChunks(resp.Value); err != nil {
		return nil, fmt.Errorf("decode hard link %x: %w", linkId, err)
	}
	record.HardLinkId = linkId
	return record.ToProtoEntry(), nil
}

// linkName makes key a name of the target's hard-linked file linkId and returns
// it as stored. existing is what key holds now. It returns nil when the target
// has no such file yet and existing cannot become it. condition guards existing.
func (fs *FilerSink) linkName(client filer_pb.SeaweedFilerClient, key string, existing *filer_pb.Entry, linkId []byte, signatures []int32, condition *filer_pb.WriteCondition) (*filer_pb.Entry, error) {
	dir, name := util.FullPath(key).DirAndName()
	linked, err := linkedFile(client, util.FullPath(key), linkId)
	if err != nil {
		return nil, err
	}
	if linked == nil {
		if existing == nil || len(existing.HardLinkId) > 0 {
			return nil, nil
		}
		linked = proto.Clone(existing).(*filer_pb.Entry)
		linked.HardLinkCounter = 0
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
			Directory: dir, Entry: linked, IsFromOtherCluster: true, Signatures: signatures, Condition: condition,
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

// sourceFile looks up what replayed, an entry that was at sourcePath, is now. A
// write of a hard-linked file is sent under one name: when that name is gone or
// another file, nameReused, the file is looked up by its link instead. A name
// the source has yet to update says nothing.
func (fs *FilerSink) sourceFile(sourcePath util.FullPath, replayed *filer_pb.Entry) (live *filer_pb.Entry, nameReused bool, err error) {
	live, err = fs.sourceEntry(sourcePath)
	linkId := replayed.GetHardLinkId()
	if len(linkId) == 0 || err != nil && !isEntryNotFound(err) || err == nil && (bytes.Equal(live.GetHardLinkId(), linkId) || committedBefore(live, replayed)) {
		return live, false, err
	}
	err = fs.filerSource.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) (err error) {
		live, err = linkedFile(client, sourcePath, linkId)
		return err
	})
	if err == nil && live == nil {
		err = filer_pb.ErrNotFound
	}
	return live, true, err
}

// writeLinkedFile applies the write of a hard-linked file that came under key, a
// name that is another file by now. The name is left alone: in a two-way sync it
// may be the target that changed it, and no event would bring it back. The file
// is written under a name made for this and deleted after. satisfied tells that
// the target's file needs no write. oldEntry is as in keepsLinked.
func (fs *FilerSink) writeLinkedFile(client filer_pb.SeaweedFilerClient, key string, oldEntry, entry *filer_pb.Entry, signatures []int32, satisfied func(linked *filer_pb.Entry) bool) error {
	linkId := fs.targetLinkId(entry.HardLinkId)
	linked, err := linkedFile(client, util.FullPath(key), linkId)
	// without a name on the target there is nothing to write: names it gets later come with events of their own
	if err != nil || linked == nil {
		return err
	}
	// named by the link id, so that an interrupted run's is found again
	ownKey, own, err := fs.freeLinkName(client, key, linkId)
	if err != nil {
		return err
	}
	done := satisfied(linked)
	if !done {
		if done, err = fs.keepsLinked(client, key, linked, oldEntry, entry); err != nil {
			return err
		}
	}
	if !done {
		if own == nil {
			if own, err = fs.linkName(client, ownKey, nil, linkId, signatures, nil); isLinkRefused(err) {
				glog.Warningf("skip %s, a write of a file in another bucket: %v", key, err)
				return nil
			}
		}
		if err == nil && own != nil {
			err = fs.writeEntry(client, ownKey, own, entry, signatures, nil)
		}
	}
	if own == nil {
		return err
	}
	return joinCleanup(err, fs.deleteEntry(ownKey, nil, true, false, signatures))
}

// joinCleanup adds what a cleanup failed with to err. A write the sink gave up on
// then counts as failed: its event has to come again for the cleanup.
func joinCleanup(err, cleanupErr error) error {
	if cleanupErr != nil && errors.Is(err, ErrGaveUp) {
		return fmt.Errorf("clean up after %v: %w", err, cleanupErr)
	}
	return errors.Join(err, cleanupErr)
}

// freeLinkName returns a path near key, in a directory that exists or the
// synced one, that holds nothing or, as own, a name of the file linkId.
func (fs *FilerSink) freeLinkName(client filer_pb.SeaweedFilerClient, key string, linkId []byte) (ownKey string, own *filer_pb.Entry, err error) {
	lookup := func(path util.FullPath) (*filer_pb.Entry, error) {
		dir, name := path.DirAndName()
		resp, err := filer_pb.LookupEntry(context.Background(), client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
		if isEntryNotFound(err) {
			return nil, nil
		}
		return resp.GetEntry(), err
	}
	parent, _ := util.FullPath(key).DirAndName()
	for parent != "/" && parent != strings.TrimSuffix(fs.dir, "/") {
		entry, err := lookup(util.FullPath(parent))
		if err != nil {
			return "", nil, err
		}
		if entry.GetIsDirectory() {
			break
		}
		parent, _ = util.FullPath(parent).DirAndName()
	}
	for i := 0; ; i++ {
		path := util.NewFullPath(parent, fmt.Sprintf(".sync-%x-%d", linkId, i))
		entry, err := lookup(path)
		if err != nil || entry == nil || bytes.Equal(entry.HardLinkId, linkId) {
			return string(path), entry, err
		}
	}
}

// keepsLink reports whether existing, a hard-linked name on the target, stays
// one after an update of a file that has no link in the event. In a two-way
// sync the link may still be on its way to the source. Else the source decides:
// it linked the file later, or the link was made on the target, as a snapshot
// that must not change with the file.
func (fs *FilerSink) keepsLink(targetKey string, existing *filer_pb.Entry) (bool, error) {
	if fs.twoWay {
		return true, nil
	}
	sourcePath, ok := fs.targetPathToSourcePath(targetKey)
	if !ok {
		return false, nil
	}
	live, err := fs.sourceEntry(sourcePath)
	if err != nil && !isEntryNotFound(err) {
		return false, err
	}
	return len(live.GetHardLinkId()) > 0 && fs.sameLink(existing, live), nil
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
