package mount

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// resendFiler is appendFiler, dropping the chunks of an append that are in the
// entry already, as a filer that reports the capability does. The first refuse calls fail before
// they store anything.
type resendFiler struct {
	*appendFiler
	refuse  int32
	refused error
}

func (s *resendFiler) AppendToEntry(ctx context.Context, req *filer_pb.AppendToEntryRequest) (*filer_pb.AppendToEntryResponse, error) {
	if s.appends.Load() < s.refuse {
		s.appends.Add(1)
		return nil, s.refused
	}
	s.mu.Lock()
	req.Chunks, _ = filer_pb.AppendRunUnlisted(req.Chunks, filer_pb.ListedFileIds(s.stored.GetChunks()))
	s.mu.Unlock()
	return s.appendFiler.AppendToEntry(ctx, req)
}

func newResendFlush(t *testing.T) (*WFS, *FileHandle, *resendFiler) {
	t.Helper()
	pause := appendResendPause
	appendResendPause = time.Millisecond
	t.Cleanup(func() { appendResendPause = pause })
	wfs, fh, fake := newAppendFlush(t, true)
	fake.capabilities = append(fake.capabilities, filer_pb.CapabilityAppendResend)
	resend := &resendFiler{appendFiler: fake}
	startFakeFiler(t, wfs, resend)
	wfs.option.VolumeServerAccess = "direct"
	wfs.filerCaps.Store(nil)
	return wfs, fh, resend
}

// The filer stored the append and its reply was lost: the flush succeeds and
// the record is in the file once.
func TestAppendWhoseReplyIsLostSucceeds(t *testing.T) {
	wfs, fh, fake := newResendFlush(t)
	fake.dropAppendReply = true
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("close = %v, want OK: the record is in the file", got)
	}
	if got := fake.appends.Load(); got != 1 {
		t.Fatalf("AppendToEntry calls = %d, want 1: the lookup shows the record", got)
	}
	wantFileOfThreeRecords(t, fh, fake.appendFiler)
}

// The connection broke before the filer stored anything, as when it restarts:
// the append is sent again.
func TestAppendThatDidNotArriveIsSentAgain(t *testing.T) {
	wfs, fh, fake := newResendFlush(t)
	fake.refuse, fake.refused = 2, status.Error(codes.Unavailable, "connection reset by peer")
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("close = %v, want OK after a resend", got)
	}
	wantFileOfThreeRecords(t, fh, fake.appendFiler)
}

// Nothing answers for as long as a flush tries, while the first attempt did
// store the record. The flush fails, the handle keeps the record, and its next
// flush neither loses it nor stores it twice.
func TestAppendWithoutAnAnswerIsKeptForTheNextFlush(t *testing.T) {
	shortFilerRetry(t)
	wfs, fh, fake := newResendFlush(t)
	fake.dropAppendReply = true
	fake.failLookups.Store(true)
	timeout := metadataFlushTimeout
	metadataFlushTimeout = 2 * time.Second
	t.Cleanup(func() { metadataFlushTimeout = timeout })
	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("fsync = %v, want EIO", got)
	}
	if !fh.dirtyMetadata.Load() {
		t.Fatal("the handle gave the record up")
	}
	fake.dropAppendReply = false
	fake.failLookups.Store(false)
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("the next fsync = %v, want OK", got)
	}
	wantFileOfThreeRecords(t, fh, fake.appendFiler)
}

// A refusal is not sent again.
func TestAppendThatIsRefusedIsNotSentAgain(t *testing.T) {
	wfs, fh, fake := newResendFlush(t)
	fake.refuse, fake.refused = 100, status.Error(codes.PermissionDenied, "read only")
	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("close = %v, want EIO", got)
	}
	if got := fake.appends.Load(); got != 1 {
		t.Fatalf("AppendToEntry calls = %d, want 1", got)
	}
}

// A filer that does not report the capability would store the record twice: the
// append is not sent again.
func TestAppendIsNotSentAgainToAFilerThatWouldStoreItTwice(t *testing.T) {
	wfs, fh, fake := newResendFlush(t)
	fake.capabilities = []string{filer_pb.CapabilityAppendConditions}
	fake.refuse, fake.refused = 1, status.Error(codes.Unavailable, "connection reset by peer")
	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("close = %v, want EIO", got)
	}
	if got := fake.appends.Load(); got != 1 {
		t.Fatalf("AppendToEntry calls = %d, want 1", got)
	}
}

// An entry read without an inode cannot be told from a file created at the
// name since, which the resend would extend: it is not sent again.
func TestAppendToAnEntryWithoutAnInodeIsNotSentAgain(t *testing.T) {
	wfs, fh, fake := newResendFlush(t)
	base := proto.Clone(fh.baseEntry.Load()).(*filer_pb.Entry)
	base.Attributes.Inode = 0
	fh.setAuthoritativeBase(base)
	fake.refuse, fake.refused = 1, status.Error(codes.Unavailable, "connection reset by peer")
	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("close = %v, want EIO", got)
	}
	if got := fake.appends.Load(); got != 1 {
		t.Fatalf("AppendToEntry calls = %d, want 1", got)
	}
}

// A peer merged the bloated file after the append landed and lost its reply:
// the record's bytes are in the file under new ids, so it is not sent again.
func TestAppendIsNotSentAgainOverAPeersRewrite(t *testing.T) {
	wfs, fh, fake := newResendFlush(t)
	fake.dropAppendReply = true
	fake.afterAppend = func() {
		fake.mu.Lock()
		defer fake.mu.Unlock()
		for i, c := range fake.stored.Chunks {
			c.FileId = fmt.Sprintf("7,%02x0123abcd", i+1)
		}
	}
	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("close = %v, want EIO: the outcome cannot be told", got)
	}
	if got := fake.appends.Load(); got != 1 {
		t.Fatalf("AppendToEntry calls = %d, want 1: a resend would place the record twice", got)
	}
	if fh.dirtyMetadata.Load() {
		t.Fatal("the handle kept the record, its next flush would send it")
	}
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("the next close = %v, want OK", got)
	}
	if got := fake.appends.Load(); got != 1 {
		t.Fatalf("AppendToEntry calls = %d, want 1 after the next flush", got)
	}
}

// The append landed and lost its reply, a peer merged the file, and the entry
// cannot be read: without a look at it the record is not sent again.
func TestAppendIsNotSentAgainWithoutALookAtTheEntry(t *testing.T) {
	shortFilerRetry(t)
	wfs, fh, fake := newResendFlush(t)
	fake.dropAppendReply = true
	fake.failLookups.Store(true)
	fake.afterAppend = func() {
		fake.mu.Lock()
		defer fake.mu.Unlock()
		for i, c := range fake.stored.Chunks {
			c.FileId = fmt.Sprintf("7,%02x0123abcd", i+1)
		}
	}
	timeout := metadataFlushTimeout
	metadataFlushTimeout = 2 * time.Second
	t.Cleanup(func() { metadataFlushTimeout = timeout })
	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("fsync = %v, want EIO", got)
	}
	if got := fake.appends.Load(); got != 1 {
		t.Fatalf("AppendToEntry calls = %d, want 1: a resend would place the record twice", got)
	}
	if !fh.dirtyMetadata.Load() {
		t.Fatal("the handle gave the record up")
	}
	// The next flush reads the entry, merged since the record was first sent.
	fake.dropAppendReply = false
	fake.failLookups.Store(false)
	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("the next fsync = %v, want EIO: the outcome cannot be told", got)
	}
	if got := fake.appends.Load(); got != 1 {
		t.Fatalf("AppendToEntry calls = %d, want 1: the kept record was sent over the merge", got)
	}
}

// The base cannot be told to be in the file, as when a manifest of it cannot
// be read: the record is kept, not given up.
func TestAppendIsKeptWhileItsBaseCannotBeChecked(t *testing.T) {
	wfs, fh, fake := newResendFlush(t)
	fake.dropAppendReply = true
	fake.afterAppend = func() {
		fake.mu.Lock()
		defer fake.mu.Unlock()
		fake.stored.Chunks = []*filer_pb.FileChunk{{FileId: "9,01deadbeef", Size: fake.stored.Attributes.FileSize, IsChunkManifest: true}}
	}
	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("fsync = %v, want EIO", got)
	}
	if got := fake.appends.Load(); got != 1 {
		t.Fatalf("AppendToEntry calls = %d, want 1", got)
	}
	if !fh.dirtyMetadata.Load() {
		t.Fatal("the handle gave the record up")
	}
}
