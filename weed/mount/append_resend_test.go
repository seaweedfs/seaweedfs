package mount

import (
	"context"
	"fmt"
	"sync/atomic"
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
// next dropReplies replies are lost after the append is stored. With
// dropCreateReplies so are those of creates, stored or refused. With moved, lookups
// find nothing at the file's name.
type resendFiler struct {
	*appendFiler
	refuse            int32
	refused           error
	dropReplies       int
	dropCreateReplies atomic.Bool
	moved             atomic.Bool
	old               bool
}

func (s *resendFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if s.moved.Load() {
		return nil, status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())
	}
	return s.appendFiler.LookupDirectoryEntry(ctx, req)
}

func (s *resendFiler) CreateEntry(ctx context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	resp, err := s.appendFiler.CreateEntry(ctx, req)
	if s.dropCreateReplies.Load() {
		return nil, status.Error(codes.DataLoss, "the reply is lost") // which is not retried for seconds
	}
	return resp, err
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

// unansweredAppends is how often a flush sends its record if no filer answers.
const unansweredAppends = (metadataFlushRetries + 1) * appendResendAttempts

func newResendFlush(t *testing.T) (*WFS, *FileHandle, *resendFiler) {
	t.Helper()
	quickFlushRetries(t)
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
	fake.dropReplies = unansweredAppends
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
	fake.refuse, fake.refused = unansweredAppends, filer_pb.LockUnsettledError("no lock")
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
	fake.dropReplies = unansweredAppends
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

// A filer that restarts can be away for longer than a record is sent again in one go. The
// flush does not fail for that: one without an append goes on for longer, too.
func TestAppendOutlastsAFilerThatIsAwayForAWhile(t *testing.T) {
	wfs, fh, fake := newResendFlush(t)
	fake.dropReplies = unansweredAppends - 1
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("close = %v, want OK", got)
	}
	wantAppends(t, fake, unansweredAppends)
	wantFileOfThreeRecords(t, fh, fake.appendFiler)
}

// -retryTimeLimit says how long a program is to wait for a filer that is away. It is for all
// attempts of a flush together, also for the flush of a release, whose commit has no budget.
func TestAppendIsSentAgainUntilTheRetryTimeLimit(t *testing.T) {
	limit, wait, flushTimeout := util.RetryTotalTime, util.RetryWaitTime, metadataFlushTimeout
	t.Cleanup(func() { util.RetryTotalTime, util.RetryWaitTime, metadataFlushTimeout = limit, wait, flushTimeout })
	metadataFlushTimeout, util.RetryWaitTime = 50*time.Millisecond, 10*time.Millisecond

	for name, flush := range map[string]func(wfs *WFS, fh *FileHandle) fuse.Status{
		"close": flushAppendHandle,
		"release": func(wfs *WFS, fh *FileHandle) fuse.Status {
			return wfs.doFlush(context.Background(), fh, 0, 0, false, 0)
		},
	} {
		t.Run(name, func(t *testing.T) {
			util.RetryTotalTime = time.Minute
			wfs, fh, fake := newResendFlush(t)
			fake.dropReplies = 2 * unansweredAppends
			if got := flush(wfs, fh); got != fuse.OK {
				t.Fatalf("flush = %v, want OK", got)
			}
			wantAppends(t, fake, 2*unansweredAppends+1)
			wantFileOfThreeRecords(t, fh, fake.appendFiler)

			util.RetryTotalTime = 500 * time.Millisecond
			wfs, fh, fake = newResendFlush(t)
			fake.dropReplies = 1 << 20
			start := time.Now()
			if got := flush(wfs, fh); got != fuse.EIO {
				t.Fatalf("flush = %v, want EIO", got)
			}
			if took := time.Since(start); took < util.RetryTotalTime/2 || took > 3*util.RetryTotalTime {
				t.Fatalf("the flush took %v with a limit of %v", took, util.RetryTotalTime)
			}
			if !fh.dirtyMetadata.Load() {
				t.Fatal("the handle gave the record up")
			}

			// The limit ends the attempts. It does not cut one short.
			util.RetryTotalTime, metadataFlushTimeout = time.Millisecond, flushTimeout
			defer func() { metadataFlushTimeout = 50 * time.Millisecond }()
			wfs, fh, fake = newResendFlush(t)
			fake.dropReplies = 1 << 20
			if got := flush(wfs, fh); got != fuse.EIO {
				t.Fatalf("flush = %v, want EIO", got)
			}
			wantAppends(t, fake, appendResendAttempts)
		})
	}
}

// Other clients keep renaming the file while no append is answered. A close that follows it
// has one -retryTimeLimit, not one for each name.
func TestAppendThatFollowsRenamesHasOneRetryTimeLimit(t *testing.T) {
	limit, wait, flushTimeout := util.RetryTotalTime, util.RetryWaitTime, metadataFlushTimeout
	t.Cleanup(func() { util.RetryTotalTime, util.RetryWaitTime, metadataFlushTimeout = limit, wait, flushTimeout })
	metadataFlushTimeout, util.RetryWaitTime, util.RetryTotalTime = 50*time.Millisecond, 10*time.Millisecond, 2*time.Second

	wfs, fh, fake := newResendFlush(t)
	fake.dropReplies = 1 << 20
	fake.moved.Store(true)
	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		for n := 1; ; n++ {
			select {
			case <-stop:
				return
			case <-time.After(50 * time.Millisecond):
				wfs.inodeToPath.MovePath(fh.FullPath(), util.FullPath(fmt.Sprintf("/dir/file%d", n)), fh.inode)
			}
		}
	}()
	start := time.Now()
	got := flushAppendHandle(wfs, fh)
	took := time.Since(start)
	close(stop)
	<-stopped
	if got != fuse.EIO {
		t.Fatalf("close = %v, want EIO", got)
	}
	if took < util.RetryTotalTime/2 || took > 2*util.RetryTotalTime {
		t.Fatalf("the close took %v with a limit of %v", took, util.RetryTotalTime)
	}
	if !fh.dirtyMetadata.Load() {
		t.Fatal("the handle gave the record up")
	}
	// Once the filer answers again, the record is stored under the name of then.
	fake.dropReplies = 0
	fake.moved.Store(false)
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("the next close = %v, want OK", got)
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
	fake.dropReplies = unansweredAppends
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
	fake.dropReplies = unansweredAppends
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

// A periodic flush has sent the kept record too, and its answer was lost as well. That the
// filer has the record is then no sign that the handle has cut it since: an event that shows
// it leaves it in the handle's entry, and neither flush takes it out of the file.
func TestKeptAppendThatAPeriodicFlushSentToo(t *testing.T) {
	for i := range 8 {
		merge, periodic, behind := i&1 != 0, i&2 != 0, i&4 != 0
		t.Run(fmt.Sprintf("merge %v periodic %v behind a peer's %v", merge, periodic, behind), func(t *testing.T) {
			wfs, fh, fake := newResendFlush(t)
			wfs.option.ConcurrentWriteMerge = merge
			if got := flushAppendHandle(wfs, fh); got != fuse.OK {
				t.Fatalf("the first fsync = %v, want OK", got)
			}
			writeRecordAt(t, fh, int64(fake.entry().Attributes.FileSize), laterRecord)
			// Only with -concurrentWriteMerge does a handle with writes take a peer's before its next fsync.
			want, heard := 4, merge || !behind
			if behind { // the filer puts the record elsewhere than the handle has it
				peerAppendsRecord(fake.appendFiler, "7,01637037d7", peerRecord)
				want++
			}
			fake.dropReplies = unansweredAppends
			if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
				t.Fatalf("fsync = %v, want EIO", got)
			}
			fake.dropCreateReplies.Store(true)
			if err := wfs.flushFileMetadata(fh); err == nil {
				t.Fatal("the periodic flush got an answer")
			}
			fake.dropCreateReplies.Store(false)

			stored := fake.entry()
			wfs.invalidateOpenFileHandle(meta_cache.EntryInvalidation{Path: util.FullPath("/dir/file"), Entry: fake.entry(), TsNs: 6000})
			if held := fh.GetEntry().GetEntry(); heard && len(held.Chunks) != want {
				t.Errorf("the handle holds %v, want the %d records", held.Chunks, want)
			}
			if periodic {
				if err := wfs.flushFileMetadata(fh); heard && err != nil {
					t.Errorf("the next periodic flush: %v", err)
				}
			}
			if got := flushAppendHandle(wfs, fh); got != fuse.OK {
				t.Errorf("the next fsync = %v, want OK", got)
			}
			if got := fake.entry(); len(stored.Chunks) != want || !sameChunkIds(got, stored) {
				t.Errorf("stored %v, want the %d records %v", got.Chunks, want, stored.Chunks)
			}
		})
	}
}

// The periodic flush can find the kept record in the file before the event that shows it
// is heard. Another client's record in front of it stays, and the kept one is not moved.
func TestPeriodicFlushLeavesAKeptAppendWhereTheFilerPutIt(t *testing.T) {
	sleep := metadataFlushSleep
	metadataFlushSleep = func(context.Context, time.Duration) {}
	t.Cleanup(func() { metadataFlushSleep = sleep })
	for i := range 4 {
		merge, lost := i&1 != 0, i&2 != 0
		t.Run(fmt.Sprintf("merge %v lost %v", merge, lost), func(t *testing.T) {
			wfs, fh, fake := newResendFlush(t)
			wfs.option.ConcurrentWriteMerge = merge
			if got := flushAppendHandle(wfs, fh); got != fuse.OK {
				t.Fatalf("the first fsync = %v, want OK", got)
			}
			writeRecordAt(t, fh, int64(fake.entry().Attributes.FileSize), laterRecord)
			peerAppendsRecord(fake.appendFiler, "7,01637037d7", peerRecord)
			fake.dropReplies = unansweredAppends
			if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
				t.Fatalf("fsync = %v, want EIO", got)
			}
			stored := fake.entry()
			check := func(after string) {
				t.Helper()
				got := fake.entry()
				if len(stored.Chunks) != 5 || !sameChunkIds(got, stored) {
					t.Fatalf("after %s the file has %v, want %v", after, got.Chunks, stored.Chunks)
				}
				for i, c := range got.Chunks {
					if c.Offset != stored.Chunks[i].Offset {
						t.Errorf("after %s %s is at %d, want %d", after, c.GetFileIdString(), c.Offset, stored.Chunks[i].Offset)
					}
				}
			}
			if lost {
				fake.dropCreateReplies.Store(true)
				if err := wfs.flushFileMetadata(fh); err == nil {
					t.Fatal("the periodic flush got an answer")
				}
				fake.dropCreateReplies.Store(false)
				check("a periodic flush without an answer")
			}
			// Without -concurrentWriteMerge it is refused, and the next fsync settles the record.
			if err := wfs.flushFileMetadata(fh); merge && err != nil {
				t.Errorf("the periodic flush: %v", err)
			}
			check("the periodic flush")
			if got := flushAppendHandle(wfs, fh); got != fuse.OK {
				t.Errorf("the next fsync = %v, want OK", got)
			}
			check("the next fsync")
		})
	}
}

// A truncate after the append was kept sets the size that the file has in the end.
func TestKeptAppendKeepsALaterTruncate(t *testing.T) {
	for i := range 4 {
		grow, behind := i&1 != 0, i&2 != 0
		t.Run(fmt.Sprintf("grow %v behind a peer's %v", grow, behind), func(t *testing.T) {
			wfs, fh, fake := newResendFlush(t)
			wfs.option.ConcurrentWriteMerge = true
			if got := flushAppendHandle(wfs, fh); got != fuse.OK {
				t.Fatalf("the first fsync = %v, want OK", got)
			}
			end := fake.entry().Attributes.FileSize
			writeRecordAt(t, fh, int64(end), laterRecord)
			if behind {
				peerAppendsRecord(fake.appendFiler, "7,01637037d7", peerRecord)
			}
			fake.dropReplies = unansweredAppends
			if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
				t.Fatalf("fsync = %v, want EIO", got)
			}
			size := end + 5
			if grow {
				size = end + 100
			}
			in := &fuse.SetAttrIn{}
			in.NodeId, in.Fh, in.Size, in.Valid = fh.inode, uint64(fh.fh), size, fuse.FATTR_SIZE|fuse.FATTR_FH
			if got := wfs.SetAttr(nil, in, &fuse.AttrOut{}); got != fuse.OK {
				t.Fatalf("truncate = %v, want OK", got)
			}
			if got := flushAppendHandle(wfs, fh); got != fuse.OK {
				t.Errorf("the next fsync = %v, want OK", got)
			}
			if got := fake.entry().Attributes.FileSize; got != size {
				t.Errorf("the file has %d bytes, want %d", got, size)
			}
		})
	}
}
