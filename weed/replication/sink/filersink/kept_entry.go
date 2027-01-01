package filersink

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_objectlock"
)

// A delete can leave what only the target has (see DeleteEntryVersion), and the
// source can then use the name again. The target still keeps its own. Such an
// event is logged and done: the filer would refuse it each time, and a failed
// event holds up the whole sync.

// errKeepsOwn tells that the target keeps what it has at a path, which is not
// a copy of what the source had there.
var errKeepsOwn = errors.New("the target keeps its own entry")

// keepsOwn reports whether existing, at key on the target, stays when the
// source has entry there: one of them is a folder and the other a file, or
// existing is another object, under Object Lock.
func (fs *FilerSink) keepsOwn(client filer_pb.SeaweedFilerClient, key string, existing, entry *filer_pb.Entry) (bool, error) {
	if otherKind(existing, entry) {
		return true, nil
	}
	if sameWrite(existing, entry) || !s3_objectlock.EntryHasActiveLock(existing, time.Now()) {
		return false, nil
	}
	return fs.inObjectLockBucket(client, key)
}

// keepsLinked is keepsOwn for what the names of a hard-linked file share, which
// a write of entry under any of them replaces. oldEntry, if known, is what the
// source had before.
func (fs *FilerSink) keepsLinked(client filer_pb.SeaweedFilerClient, key string, linked, oldEntry, entry *filer_pb.Entry) (bool, error) {
	if oldEntry != nil && sameWrite(linked, oldEntry) {
		return false, nil
	}
	kept, err := fs.keepsOwn(client, key, linked, entry)
	if kept {
		glog.Errorf("skip the write of %s, it is not synced: the target keeps the linked file it has", key)
	}
	return kept, err
}

// keepsMoveTarget reports whether the target keeps what it has at key, where the
// source has moved entry to. refused tells that the filer did not make the move,
// as it does for a folder that is not empty.
func (fs *FilerSink) keepsMoveTarget(key string, entry *filer_pb.Entry, refused bool) (kept bool, err error) {
	err = fs.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		existing, err := lookUp(client, key)
		if err != nil || existing == nil {
			return err
		}
		if kept, err = fs.keepsOwn(client, key, existing, entry); err == nil && !kept && refused && existing.IsDirectory {
			kept, err = holdsEntries(client, key)
		}
		return err
	})
	if kept && entry.IsDirectory {
		// the events of what is in the folder follow
		glog.Warningf("the target keeps its own %s: what the source moved there is moved one by one", key)
	} else if kept {
		glog.Errorf("skip the move to %s, it is not synced: the target keeps what it has there", key)
	}
	return kept, err
}

func holdsEntries(client filer_pb.SeaweedFilerClient, dir string) (bool, error) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := client.ListEntries(ctx, &filer_pb.ListEntriesRequest{Directory: dir, Limit: 1, OmitChunks: true})
	if err != nil {
		return false, err
	}
	if _, err = stream.Recv(); errors.Is(err, io.EOF) {
		return false, nil
	}
	return err == nil, err
}

func otherKind(a, b *filer_pb.Entry) bool {
	return a != nil && b != nil && a.IsDirectory != b.IsDirectory
}

// sameWrite reports whether two entries are of one write of an object: changes
// to its attributes keep the mtime.
func sameWrite(a, b *filer_pb.Entry) bool {
	return sameObjectVersion(a, b) || getEntryMtimeNs(a) == getEntryMtimeNs(b)
}
