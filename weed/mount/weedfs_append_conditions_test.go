package mount

import (
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// The append names the entry it extends: it must exist, with the inode the
// handle knows.
func TestAppendSendsExistenceConditions(t *testing.T) {
	wfs, fh, fake := newAppendFlush(t, true)
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("close = %v, want OK", got)
	}
	fake.mu.Lock()
	req := fake.lastAppend
	fake.mu.Unlock()
	if req == nil || !req.MustExist || req.ExpectedInode != appendFileInode {
		t.Fatalf("append request %+v, want must_exist and expected_inode %d", req, appendFileInode)
	}
	wantFileOfThreeRecords(t, fh, fake)
}

// The file was deleted while open for append: the append does not create it
// again. The writer gets EIO and the handle keeps its bytes (nothing was
// placed), so every later flush is refused the same way.
func TestAppendToDeletedFileIsRefusedNotRecreated(t *testing.T) {
	wfs, fh, fake := newAppendFlush(t, true)
	fake.mu.Lock()
	fake.stored = nil
	fake.mu.Unlock()

	for i := 0; i < 2; i++ {
		if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
			t.Fatalf("flush %d of an append to a deleted file = %v, want EIO", i, got)
		}
		if fake.entry() != nil {
			t.Fatalf("flush %d created the deleted file again: %v", i, fake.entry())
		}
		if !fh.dirtyMetadata {
			t.Fatalf("flush %d gave the bytes up, but nothing was placed", i)
		}
	}
	if got := fake.creates.Load(); got != 0 {
		t.Fatalf("CreateEntry calls = %d, want 0: no other flush may publish the record", got)
	}
}

// The file was deleted and created again at the name: the append is refused
// and the new file keeps its content.
func TestAppendToReplacedFileIsRefused(t *testing.T) {
	wfs, fh, fake := newAppendFlush(t, true)
	fake.mu.Lock()
	fake.stored.Attributes.Inode = appendFileInode + 1
	before := proto.Clone(fake.stored).(*filer_pb.Entry)
	fake.mu.Unlock()

	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("flush of an append to a replaced file = %v, want EIO", got)
	}
	if !sameChunkIds(fake.entry(), before) {
		t.Fatalf("the replacing file changed: %v, was %v", fake.entry().Chunks, before.Chunks)
	}
	if !fh.dirtyMetadata {
		t.Fatal("the bytes were given up, but nothing was placed")
	}
}

// A filer that does not advertise the conditions would create a deleted
// file: the flush is the ordinary one, as with a filer without AppendToEntry.
func TestAppendToFilerWithoutConditionsTakesOrdinaryFlush(t *testing.T) {
	wfs, fh, fake := newAppendFlush(t, true)
	fake.capabilities = nil
	flushAppendHandle(wfs, fh)
	if got := fake.appends.Load(); got != 0 {
		t.Fatalf("AppendToEntry calls = %d, want 0 to a filer that does not check the conditions", got)
	}
	if got := fake.creates.Load(); got == 0 {
		t.Fatal("no CreateEntry: the ordinary flush did not run")
	}
}

// A filer that advertised the conditions answers without saying it checked
// them (downgraded or swapped since): it may have created the file, so the
// outcome is unknown, and the bytes are given up as for a lost reply.
func TestAppendReplyWithoutCheckedFieldIsUnknownOutcome(t *testing.T) {
	wfs, fh, fake := newAppendFlush(t, true)
	fake.uncheckedReply = true
	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("flush = %v, want EIO for an unchecked reply", got)
	}
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("close after the error = %v, want OK with nothing left to publish", got)
	}
	if got := fake.appends.Load(); got != 1 {
		t.Fatalf("AppendToEntry calls = %d, want 1", got)
	}
}

// A limit, not a guarantee: the inode a mount gives a new file is
// hash(path) + 37 x the creation second, moved on only past numbers this
// mount holds. A file removed and created again at the name within the same
// second, by a mount that no longer holds the old number, gets the same
// inode, and expected_inode does not tell the two files apart.
func TestInodeOfRecreateInTheSameSecondRepeats(t *testing.T) {
	paths := NewInodeToPath(util.FullPath("/"), 0)
	now := time.Now().Unix()
	first := paths.AllocateInode("/dir/file", now)
	if second := paths.AllocateInode("/dir/file", now); second != first {
		t.Fatalf("second create in the same second got inode %d, the first %d: the limit no longer holds, update the append's doc", second, first)
	}
	if later := paths.AllocateInode("/dir/file", now+1); later == first {
		t.Fatalf("a create one second later got the same inode %d", later)
	}
}
