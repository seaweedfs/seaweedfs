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

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// resendFiler is appendFiler checking a resend as a filer that reports the
// capability does, unless old is set: then it is an older filer, which reads
// only chunks. The first refuse calls fail before they store anything, and the
// next dropReplies replies are lost after the append is stored.
type resendFiler struct {
	*appendFiler
	refuse      int32
	refused     error
	dropReplies int
	old         bool
}

func (s *resendFiler) AppendToEntry(ctx context.Context, req *filer_pb.AppendToEntryRequest) (*filer_pb.AppendToEntryResponse, error) {
	if s.appends.Load() < s.refuse {
		s.appends.Add(1)
		return nil, s.refused
	}
	resend := len(req.ResendChunks) > 0 && !s.old
	req = proto.Clone(req).(*filer_pb.AppendToEntryRequest)
	if !s.old {
		s.mu.Lock()
		stored := s.stored.GetChunks()
		listed := filer_pb.ListedFileIds(stored)
		if resend {
			if filer.HasChunkManifest(stored) {
				s.mu.Unlock()
				s.appends.Add(1)
				return nil, status.Error(codes.Unavailable, "the manifest cannot be read")
			}
			missing, rewritten := filer_pb.AppendResendMissing(req.ResendChunks, req.ResendBaseFileIds, listed)
			if rewritten {
				s.mu.Unlock()
				s.appends.Add(1)
				return nil, status.Error(codes.FailedPrecondition, "changed since the first send")
			}
			req.Chunks, req.ResendChunks = missing, nil
		} else {
			req.Chunks, _ = filer_pb.AppendRunUnlisted(req.Chunks, listed)
		}
		s.mu.Unlock()
	}
	resp, err := s.appendFiler.AppendToEntry(ctx, req)
	if err == nil && s.dropReplies > 0 {
		s.dropReplies--
		return nil, status.Error(codes.Unavailable, "connection reset after the request was sent")
	}
	if err == nil {
		resp.ResendChecked = resend
	}
	return resp, err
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

// The filer has a kept append behind another client's record, whose event is not here. A
// periodic flush that merges leaves both where they are.
func TestPeriodicFlushOfAKeptAppendThatIsStored(t *testing.T) {
	wfs, fh, fake := newResendFlush(t)
	wfs.option.ConcurrentWriteMerge = true
	fake.dropReplies = appendResendAttempts
	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("close = %v, want EIO", got)
	}
	if err := wfs.flushFileMetadata(fh); err != nil {
		t.Fatal(err)
	}
	wantFileOfThreeRecords(t, fh, fake.appendFiler)
}

// renameStoredChunks rewrites the stored file under new ids, as a peer's merge
// of a bloated file does.
func renameStoredChunks(fake *resendFiler) {
	fake.mu.Lock()
	defer fake.mu.Unlock()
	for i, c := range fake.stored.Chunks {
		c.FileId = fmt.Sprintf("7,%02x0123abcd", i+1)
	}
}

func wantAppends(t *testing.T, fake *resendFiler, want int32) {
	t.Helper()
	if got := fake.appends.Load(); got != want {
		t.Fatalf("AppendToEntry calls = %d, want %d", got, want)
	}
}

// The filer stored the append and its reply was lost: the resend finds the
// record, the flush succeeds, and the record is in the file once.
func TestAppendWhoseReplyIsLostSucceeds(t *testing.T) {
	wfs, fh, fake := newResendFlush(t)
	fake.dropReplies = 1
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("close = %v, want OK: the record is in the file", got)
	}
	wantAppends(t, fake, 2)
	if got := fake.lastAppend; len(got.GetChunks()) != 0 || len(got.GetResendChunks()) != 0 {
		t.Fatalf("the resend added %v to the file", got.GetChunks())
	}
	wantFileOfThreeRecords(t, fh, fake.appendFiler)
}

// The connection broke before the filer stored anything, as when it restarts:
// the append is sent again, with the base it was first sent over.
func TestAppendThatDidNotArriveIsSentAgain(t *testing.T) {
	wfs, fh, fake := newResendFlush(t)
	fake.refuse, fake.refused = 2, status.Error(codes.Unavailable, "connection reset by peer")
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("close = %v, want OK after a resend", got)
	}
	wantAppends(t, fake, 3)
	wantFileOfThreeRecords(t, fh, fake.appendFiler)
}

// rewriteFirstRecord gives the file's first record another id, as a peer that
// rewrites it does.
func rewriteFirstRecord(fake *resendFiler) {
	fake.mu.Lock()
	defer fake.mu.Unlock()
	fake.stored.Chunks[0].FileId = "7,010123abcd"
}

// A filer that got no lock for the append stored nothing. What is sent next is
// no resend: it asks neither for a filer that checks one nor for an inode, and a
// peer may have rewritten the file in between.
func TestAppendThatGotNoLockIsSentAgainAsNew(t *testing.T) {
	for name, change := range map[string]func(fh *FileHandle, fake *resendFiler){
		"rewritten by a peer": func(_ *FileHandle, fake *resendFiler) { rewriteFirstRecord(fake) },
		"filer without the check": func(_ *FileHandle, fake *resendFiler) {
			fake.capabilities, fake.old = []string{filer_pb.CapabilityAppendConditions}, true
		},
		"entry without an inode": func(fh *FileHandle, _ *resendFiler) {
			base := proto.Clone(fh.baseEntry.Load()).(*filer_pb.Entry)
			base.Attributes.Inode = 0
			fh.setAuthoritativeBase(base)
		},
	} {
		t.Run(name, func(t *testing.T) {
			wfs, fh, fake := newResendFlush(t)
			change(fh, fake)
			fake.refuse, fake.refused = 2, filer_pb.LockUnsettledError("no lock")
			if got := flushAppendHandle(wfs, fh); got != fuse.OK {
				t.Fatalf("close = %v, want OK once the filer has the lock", got)
			}
			wantAppends(t, fake, 3)
			wantFileOfThreeRecords(t, fh, fake.appendFiler)
		})
	}
}

// No filer gets the lock for as long as a flush tries: the handle keeps the
// record as one that was never stored, for a file a peer rewrites meanwhile.
func TestAppendKeptForWantOfALockIsSentAsNew(t *testing.T) {
	wfs, fh, fake := newResendFlush(t)
	fake.refuse, fake.refused = appendResendAttempts, filer_pb.LockUnsettledError("no lock")
	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("fsync = %v, want EIO", got)
	}
	if !fh.dirtyMetadata.Load() {
		t.Fatal("the handle gave the record up")
	}
	rewriteFirstRecord(fake)
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("the next fsync = %v, want OK", got)
	}
	wantFileOfThreeRecords(t, fh, fake.appendFiler)
}

// The reply was lost and then a filer got no lock: the record is in the file from
// the first send, so what is sent next stays a resend, refused over a peer's
// rewrite.
func TestAppendWithALostReplyStaysAResendWithoutALock(t *testing.T) {
	wfs, fh, fake := newResendFlush(t)
	fake.dropReplies = 1
	fake.refused = filer_pb.LockUnsettledError("no lock")
	fake.afterAppend = func() {
		renameStoredChunks(fake)
		fake.refuse = 2
	}
	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("close = %v, want EIO: the outcome cannot be told", got)
	}
	wantAppends(t, fake, 3)
	if got := len(fake.entry().Chunks); got != 3 {
		t.Fatalf("stored chunks = %d, want 3: the record was placed twice", got)
	}
}

// Nothing answers for as long as a flush tries, while the first attempt did
// store the record. The flush fails, the handle keeps the record, and its next
// flush neither loses it nor stores it twice.
func TestAppendWithoutAnAnswerIsKeptForTheNextFlush(t *testing.T) {
	wfs, fh, fake := newResendFlush(t)
	fake.dropReplies = appendResendAttempts
	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("fsync = %v, want EIO", got)
	}
	if !fh.dirtyMetadata.Load() {
		t.Fatal("the handle gave the record up")
	}
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("the next fsync = %v, want OK", got)
	}
	if len(fake.lastAppend.GetChunks()) != 0 {
		t.Fatalf("the kept record went out as a new append: %v", fake.lastAppend)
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
	wantAppends(t, fake, 1)
}

// A filer that never reported the capability is not sent a resend.
func TestAppendIsNotSentAgainToAFilerWithoutTheCapability(t *testing.T) {
	wfs, fh, fake := newResendFlush(t)
	fake.capabilities = []string{filer_pb.CapabilityAppendConditions}
	fake.refuse, fake.refused = 1, status.Error(codes.Unavailable, "connection reset by peer")
	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("close = %v, want EIO", got)
	}
	wantAppends(t, fake, 1)
}

// The filer that takes the resend is an older one, as after a failover or a
// downgrade since the capability was read: it stores nothing, the reply does
// not say it checked the resend, and the record is given up, not stored twice.
func TestAppendResendToAnOlderFilerStoresNothing(t *testing.T) {
	wfs, fh, fake := newResendFlush(t)
	fake.dropReplies = 1
	fake.old = true
	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("close = %v, want EIO: the outcome cannot be told", got)
	}
	wantAppends(t, fake, 2)
	if fh.dirtyMetadata.Load() {
		t.Fatal("the handle kept the record, its next flush would send it")
	}
	wantFileOfThreeRecords(t, fh, fake.appendFiler)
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
	wantAppends(t, fake, 1)
}

// A peer merged the bloated file after the append landed and lost its reply:
// the record's bytes are in the file under new ids, so the filer refuses the
// resend and the record is given up.
func TestAppendIsNotSentAgainOverAPeersRewrite(t *testing.T) {
	wfs, fh, fake := newResendFlush(t)
	fake.dropReplies = 1
	fake.afterAppend = func() { renameStoredChunks(fake) }
	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("close = %v, want EIO: the outcome cannot be told", got)
	}
	wantAppends(t, fake, 2)
	if got := len(fake.entry().Chunks); got != 3 {
		t.Fatalf("stored chunks = %d, want 3: the record was placed twice", got)
	}
	if fh.dirtyMetadata.Load() {
		t.Fatal("the handle kept the record, its next flush would send it")
	}
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("the next close = %v, want OK", got)
	}
	wantAppends(t, fake, 2)
}

// A record kept by a flush, whose file a peer merged since: the next flush's
// resend is refused, and the record is not placed twice.
func TestKeptAppendIsNotSentAgainOverAPeersRewrite(t *testing.T) {
	wfs, fh, fake := newResendFlush(t)
	fake.dropReplies = appendResendAttempts
	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("fsync = %v, want EIO", got)
	}
	if !fh.dirtyMetadata.Load() {
		t.Fatal("the handle gave the record up")
	}
	renameStoredChunks(fake)
	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("the next fsync = %v, want EIO: the outcome cannot be told", got)
	}
	if got := len(fake.entry().Chunks); got != 3 {
		t.Fatalf("stored chunks = %d, want 3: the record was placed twice", got)
	}
}

// The entry cannot be checked for the record, as when a manifest of it cannot
// be read: the record is kept, not given up.
func TestAppendIsKeptWhileItsBaseCannotBeChecked(t *testing.T) {
	wfs, fh, fake := newResendFlush(t)
	fake.dropReplies = 1
	fake.afterAppend = func() {
		fake.mu.Lock()
		defer fake.mu.Unlock()
		fake.stored.Chunks = []*filer_pb.FileChunk{{FileId: "9,01deadbeef", Size: fake.stored.Attributes.FileSize, IsChunkManifest: true}}
	}
	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("fsync = %v, want EIO", got)
	}
	if got := len(fake.entry().Chunks); got != 1 {
		t.Fatalf("stored chunks = %d, want the manifest only", got)
	}
	if !fh.dirtyMetadata.Load() {
		t.Fatal("the handle gave the record up")
	}
}

// A record kept with its outcome unknown is in the file, and a peer's event
// brings the stored entry, which lists it after the peer's records, into the
// dirty handle. The handle takes the record where the filer placed it: its
// next flush succeeds, and a write since goes after it.
func TestKeptAppendAPeerEventShowsStoredTakesTheFilersOffset(t *testing.T) {
	wfs, fh, fake := newResendFlush(t)
	wfs.option.ConcurrentWriteMerge = true
	fake.dropReplies = appendResendAttempts
	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("fsync = %v, want EIO", got)
	}
	peerAppendsRecord(fake.appendFiler, "6,01637037d6", peerRecord)
	handled, _, _ := wfs.invalidateOpenFileHandle(meta_cache.EntryInvalidation{Path: util.FullPath("/dir/file"), Entry: fake.entry(), TsNs: 6000})
	if !handled {
		t.Fatal("the peer's event did not reach the dirty handle")
	}
	if fh.appendKept != nil {
		t.Fatal("the handle still keeps a record the filer's entry lists")
	}
	end := int64(fh.GetEntry().GetEntry().GetAttributes().GetFileSize())
	if want := int64(fake.entry().Attributes.FileSize); end != want {
		t.Fatalf("the handle's end is %d, want the stored %d", end, want)
	}
	writeRecordAt(t, fh, end, laterRecord)
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("the next fsync = %v, want OK", got)
	}
	stored := fake.entry()
	if got := len(stored.Chunks); got != 5 {
		t.Fatalf("stored chunks = %v, want 5: first, peer, own, peer, later", stored.Chunks)
	}
	if got, want := stored.Attributes.FileSize, uint64(len(firstRecord)+2*len(peerRecord)+len(ownRecord)+len(laterRecord)); got != want {
		t.Fatalf("stored size = %d, want %d", got, want)
	}
	if !sameChunkIds(fh.GetEntry().GetEntry(), stored) || fh.dirtyMetadata.Load() {
		t.Fatalf("handle holds %v (dirty %v), the filer %v", fh.GetEntry().GetEntry().GetChunks(), fh.dirtyMetadata.Load(), stored.Chunks)
	}
}
