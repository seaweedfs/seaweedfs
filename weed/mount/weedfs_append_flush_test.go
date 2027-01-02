package mount

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

// appendFiler keeps one stored entry, /dir/file (nil: deleted). A create with
// a condition that the entry is unchanged is refused when it changed;
// AppendToEntry checks must_exist and expected_inode and places its chunks at
// the stored end, as the filer does. With dropAppendReply the append is stored
// and its reply lost. capabilities is what GetFilerConfiguration advertises;
// with uncheckedReply the append does not say it checked the conditions, as a
// filer that ignores them.
type appendFiler struct {
	slowDataFiler
	mu              sync.Mutex
	stored          *filer_pb.Entry
	appends         atomic.Int32
	creates         atomic.Int32
	dropAppendReply bool
	failLookups     atomic.Bool // lookups fail as a lost connection
	hangLookups     atomic.Bool // lookups answer only when their caller gives up
	failConfig      atomic.Bool // GetFilerConfiguration fails
	noLogPosition   bool        // lookups answer without a log position, as an older filer
	capabilities    []string
	uncheckedReply  bool
	bareReply       bool // the reply to an append lacks the entry, as an earlier filer's
	lookups         atomic.Int32
	lastAppend      *filer_pb.AppendToEntryRequest
	// replaceAfterAppend: another file takes the name once an append is stored
	replaceAfterAppend bool
	// linkAfterAppend: a peer makes a hard link of the file once an append is stored
	linkAfterAppend bool
	// afterLookup, beforeAppend and afterAppend, when set, run once: after a lookup
	// read the entry, before an append is looked at, after one is stored
	afterLookup, beforeAppend, afterAppend func()
	// notOwnerFor: this many appends are refused as NOT_WRITE_OWNER
	notOwnerFor atomic.Int32
	// afterRefused and loseCreate, when set, run once: after a create is refused,
	// and after one is stored whose answer is lost
	afterRefused, loseCreate func()
	// failAppends, when set, answers every append, which stores nothing
	failAppends error
}

func (s *appendFiler) entry() *filer_pb.Entry {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stored == nil {
		return nil
	}
	return proto.Clone(s.stored).(*filer_pb.Entry)
}

func (s *appendFiler) GetFilerConfiguration(ctx context.Context, req *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	if s.failConfig.Load() {
		return nil, status.Error(codes.Internal, "configuration unavailable")
	}
	return &filer_pb.GetFilerConfigurationResponse{Capabilities: s.capabilities}, nil
}

func (s *appendFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	s.lookups.Add(1)
	if s.failLookups.Load() {
		return nil, status.Error(codes.Unavailable, "connection reset")
	}
	if s.hangLookups.Load() {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	entry := s.entry()
	if s.afterLookup != nil {
		s.afterLookup()
		s.afterLookup = nil
	}
	if entry == nil {
		return nil, status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())
	}
	if s.noLogPosition {
		return &filer_pb.LookupDirectoryEntryResponse{Entry: entry}, nil
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: entry, LogTsNs: appendLogTsNs, LogSignature: appendLogSignature}, nil
}

func (s *appendFiler) CreateEntry(ctx context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	s.creates.Add(1)
	s.mu.Lock()
	for _, c := range req.GetCondition().GetClauses() {
		if c.Kind == filer_pb.WriteCondition_IF_NOT_EXISTS && s.stored != nil ||
			c.Kind == filer_pb.WriteCondition_IF_ENTRY_EQUAL && !sameChunkIds(c.ExpectedEntry, s.stored) {
			if s.afterRefused != nil {
				s.afterRefused()
				s.afterRefused = nil
			}
			s.mu.Unlock()
			return &filer_pb.CreateEntryResponse{Error: "entry changed", ErrorCode: filer_pb.FilerError_PRECONDITION_FAILED}, nil
		}
	}
	s.stored = proto.Clone(req.Entry).(*filer_pb.Entry)
	s.mu.Unlock()
	if s.loseCreate != nil {
		s.loseCreate()
		s.loseCreate = nil
		return nil, status.Error(codes.Unavailable, "connection reset after the request was sent")
	}
	return s.fakeFilerServer.CreateEntry(ctx, req)
}

func (s *appendFiler) AppendToEntry(ctx context.Context, req *filer_pb.AppendToEntryRequest) (*filer_pb.AppendToEntryResponse, error) {
	s.appends.Add(1)
	if s.notOwnerFor.Add(-1) >= 0 {
		st, _ := status.New(codes.Unavailable, "not the write owner").WithDetails(&errdetails.ErrorInfo{Reason: filer_pb.NotWriteOwnerReason})
		return nil, st.Err()
	}
	if s.failAppends != nil {
		return nil, s.failAppends
	}
	s.mu.Lock()
	if s.beforeAppend != nil {
		s.beforeAppend()
		s.beforeAppend = nil
	}
	s.lastAppend = proto.Clone(req).(*filer_pb.AppendToEntryRequest)
	if req.MustExist && s.stored == nil {
		s.mu.Unlock()
		return nil, status.Error(codes.NotFound, "no entry to append to")
	}
	if req.ExpectedInode != 0 && s.stored.GetAttributes().GetInode() != req.ExpectedInode {
		s.mu.Unlock()
		return nil, status.Error(codes.FailedPrecondition, "stale inode")
	}
	if s.stored == nil {
		// without must_exist the filer creates the entry, with a new inode
		s.stored = &filer_pb.Entry{Name: req.EntryName, Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, Inode: appendFileInode + 100}}
	}
	appendChunks(s.stored, req.Chunks...)
	if len(req.Chunks) > 0 {
		s.stored.Attributes.Mtime = time.Now().Unix() // as the filer does
	}
	checked := (req.MustExist || req.ExpectedInode != 0) && !s.uncheckedReply
	resp := &filer_pb.AppendToEntryResponse{ConditionsChecked: checked, LogTsNs: appendLogTsNs, LogSignature: appendLogSignature, Entry: proto.Clone(s.stored).(*filer_pb.Entry)}
	if s.bareReply {
		resp.Entry = nil
	}
	if s.replaceAfterAppend {
		s.stored = appendBaseEntry()
		s.stored.Attributes.Inode = appendFileInode + 1
		s.stored.Chunks[0].FileId = "6,01637037d6"
	}
	if s.linkAfterAppend {
		s.stored.HardLinkId, s.stored.HardLinkCounter = []byte(appendHardLinkId), 2
	}
	s.mu.Unlock()
	if s.afterAppend != nil {
		s.afterAppend()
		s.afterAppend = nil
	}
	if s.dropAppendReply {
		return nil, status.Error(codes.Unavailable, "connection reset after the request was sent")
	}
	return resp, nil
}

// appendChunks places chunks end to end at entry's end, in their order, as the
// filer's AppendToEntry does: their own offsets are not read.
func appendChunks(entry *filer_pb.Entry, chunks ...*filer_pb.FileChunk) {
	end := int64(filer.FileSize(entry))
	for _, c := range chunks {
		c = proto.Clone(c).(*filer_pb.FileChunk)
		c.Offset = end
		end += int64(c.Size)
		entry.Chunks = append(entry.Chunks, c)
	}
	entry.Attributes.FileSize = uint64(end)
}

func sameChunkIds(a, b *filer_pb.Entry) bool {
	if len(a.GetChunks()) != len(b.GetChunks()) {
		return false
	}
	for i := range a.GetChunks() {
		if a.Chunks[i].GetFileIdString() != b.Chunks[i].GetFileIdString() || a.Chunks[i].Offset != b.Chunks[i].Offset {
			return false
		}
	}
	return true
}

var (
	firstRecord  = []byte("record 0 by a\n")
	peerRecord   = []byte("record 1 by b\n")
	ownRecord    = []byte("record 2 by a\n")
	laterRecord  = []byte("record 3 by a\n")
	peerChunkFid = "5,01637037d6"
)

const (
	appendFileInode  = 77
	appendHardLinkId = "hard-link-of-file"
	// the log position of the filer's answers, and the filer
	appendLogTsNs, appendLogSignature = 5000, 9
)

// newAppendFlush opens /dir/file holding firstRecord, with O_APPEND when
// appendMode, lets another mount append peerRecord at the filer, then writes
// ownRecord at the end the handle knows, as the kernel does for an O_APPEND
// write.
func newAppendFlush(t *testing.T, appendMode bool) (*WFS, *FileHandle, *appendFiler) {
	t.Helper()
	wfs := newInvalidateTestWFS(t)
	fake := attachAppendFiler(t, wfs)

	inode := wfs.inodeToPath.Lookup(util.FullPath("/dir/file"), time.Now().Unix(), false, false, 0, false)
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, appendBaseEntry(), 4000, 0, appendMode)
	fh.setAuthoritativeBase(appendBaseEntry())
	t.Cleanup(func() { wfs.ReleaseHandle(fh.fh) })

	peerAppends(fake)
	writeOwnRecord(t, fh)
	return wfs, fh, fake
}

// appendBaseEntry is /dir/file holding firstRecord, as the filer acknowledged it.
func appendBaseEntry() *filer_pb.Entry {
	return &filer_pb.Entry{
		Name:       "file",
		Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(firstRecord)), FileMode: 0100644, Inode: appendFileInode},
		Chunks:     []*filer_pb.FileChunk{{FileId: "4,01637037d6", Offset: 0, Size: uint64(len(firstRecord)), ModifiedTsNs: 1}},
	}
}

// attachAppendFiler serves wfs's filer and volume calls from an appendFiler
// holding appendBaseEntry, advertising the append conditions.
func attachAppendFiler(t *testing.T, wfs *WFS) *appendFiler {
	t.Helper()
	fake := &appendFiler{slowDataFiler: slowDataFiler{volume: newVolumeStub(t)}, stored: appendBaseEntry(),
		capabilities: []string{filer_pb.CapabilityAppendConditions}}
	fake.serve(t, wfs)
	return fake
}

func (s *appendFiler) serve(t *testing.T, wfs *WFS) {
	t.Helper()
	wfs.option.ConcurrentWriters = 4
	wfs.option.uniqueCacheDirForWrite = t.TempDir()
	wfs.concurrentWriters = util.NewLimitedConcurrentExecutor(4)
	startFakeFiler(t, wfs, s)
	wfs.option.VolumeServerAccess = "direct"
	wfs.filerClient = wdclient.NewFilerClient(wfs.option.FilerAddresses, wfs.option.GrpcDialOption, "")
}

// peerAppends lets another mount append peerRecord at the filer.
func peerAppends(fake *appendFiler) {
	fake.mu.Lock()
	appendChunks(fake.stored, &filer_pb.FileChunk{FileId: peerChunkFid, Size: uint64(len(peerRecord)), ModifiedTsNs: 2})
	fake.mu.Unlock()
}

// writeOwnRecord writes ownRecord at the end fh knows, as the kernel does for
// an O_APPEND write.
func writeOwnRecord(t *testing.T, fh *FileHandle) {
	t.Helper()
	offset := int64(len(firstRecord))
	if _, err := fh.dirtyPages.AddPage(offset, ownRecord, true, time.Now().UnixNano()); err != nil {
		t.Fatalf("AddPage: %v", err)
	}
	fh.UpdateEntry(func(e *filer_pb.Entry) { e.Attributes.FileSize = uint64(offset) + uint64(len(ownRecord)) })
	fh.dirtyMetadata.Store(true)
	fh.dirtyContent = true
}

// shortFilerRetry has a failed filer call tried once, after a one-second
// wait, instead of over several seconds of backoff.
func shortFilerRetry(t *testing.T) {
	prev := util.RetryWaitTime
	util.RetryWaitTime = 1100 * time.Millisecond
	t.Cleanup(func() { util.RetryWaitTime = prev })
}

func flushAppendHandle(wfs *WFS, fh *FileHandle) fuse.Status {
	return wfs.Flush(nil, &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: fh.inode}, Fh: uint64(fh.fh)})
}

// wantFileOfThreeRecords checks the stored file holds the first record, the
// peer's, then this mount's, each once, and the handle holds the same.
func wantFileOfThreeRecords(t *testing.T, fh *FileHandle, fake *appendFiler) {
	t.Helper()
	stored := fake.entry()
	want := []int64{0, int64(len(firstRecord)), int64(len(firstRecord) + len(peerRecord))}
	if len(stored.Chunks) != len(want) {
		t.Fatalf("stored chunks = %v, want three records", stored.Chunks)
	}
	for i, c := range stored.Chunks {
		if c.Offset != want[i] {
			t.Fatalf("stored chunk %d at %d, want %d: %v", i, c.Offset, want[i], stored.Chunks)
		}
	}
	if stored.Chunks[1].GetFileIdString() != peerChunkFid {
		t.Fatalf("the peer's record moved: %v", stored.Chunks)
	}
	size := uint64(len(firstRecord) + len(peerRecord) + len(ownRecord))
	if got := stored.Attributes.FileSize; got != size {
		t.Fatalf("stored size = %d, want %d", got, size)
	}
	held := fh.GetEntry().GetEntry()
	if !sameChunkIds(held, stored) || held.GetAttributes().GetFileSize() != size {
		t.Fatalf("handle holds %v (size %d), the filer %v", held.GetChunks(), held.GetAttributes().GetFileSize(), stored.Chunks)
	}
	if fh.dirtyMetadata.Load() {
		t.Fatal("handle still dirty: a later flush would append the record again")
	}
}

// Two mounts append to one file: the second's close lands its record after
// the first's. The entry-equal commit refused it (EIO, the record lost), and
// with the merge option placed it at the offset its kernel chose, over the
// other's.
func TestAppendFlushPlacesRecordAfterAnotherMounts(t *testing.T) {
	wfs, fh, fake := newAppendFlush(t, true)

	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("close = %v, want OK", got)
	}
	if got := fake.appends.Load(); got != 1 {
		t.Fatalf("AppendToEntry calls = %d, want 1", got)
	}
	if got := fake.creates.Load(); got != 0 {
		t.Fatalf("CreateEntry calls = %d, want 0", got)
	}
	wantFileOfThreeRecords(t, fh, fake)
}

// The reply has the entry the append stored, and the flush takes one request: a
// filer that does not answer after it does not fail a record that is placed. An
// earlier filer's reply has no entry, and the flush looks it up.
func TestAppendFlushTakesTheStoredEntryFromTheReply(t *testing.T) {
	shortFilerRetry(t)
	for _, tt := range []struct {
		name            string
		bare, noLookups bool
		lookups         int32
		want            fuse.Status
	}{
		{"entry in the reply", false, false, 0, fuse.OK},
		{"entry in the reply, lookups fail", false, true, 0, fuse.OK},
		{"an earlier filer", true, false, 1, fuse.OK},
		{"an earlier filer, lookups fail", true, true, -1, fuse.EIO},
	} {
		t.Run(tt.name, func(t *testing.T) {
			wfs, fh, fake := newAppendFlush(t, true)
			mapper, err := meta_cache.NewUidGidMapper("123:5000", "456:6000")
			if err != nil {
				t.Fatal(err)
			}
			*wfs.option.UidGidMapper = *mapper
			fake.stored.Attributes.Uid, fake.stored.Attributes.Gid = 5000, 6000
			fake.bareReply = tt.bare
			fake.failLookups.Store(tt.noLookups)
			before := fake.lookups.Load()
			if got := flushAppendHandle(wfs, fh); got != tt.want {
				t.Fatalf("close = %v, want %v", got, tt.want)
			}
			if tt.want != fuse.OK {
				return
			}
			if got := fake.lookups.Load() - before; got != tt.lookups {
				t.Errorf("lookups = %d, want %d", got, tt.lookups)
			}
			wantFileOfThreeRecords(t, fh, fake)
			if a := fh.GetEntry().GetEntry().GetAttributes(); a.GetUid() != 123 || a.GetGid() != 456 {
				t.Errorf("the handle's owner is %d:%d, want the local 123:456", a.GetUid(), a.GetGid())
			}
			if ts, signature := fh.entryVersionTsNs.Load(), fh.entryVersionSignature.Load(); ts != appendLogTsNs || signature != appendLogSignature {
				t.Errorf("the handle's position is %d of filer %d, want %d of %d", ts, signature, appendLogTsNs, appendLogSignature)
			}
		})
	}
}

// deliverPeerEvent hands the filer's entry to wfs as the metadata event of the
// peer's append, as the subscription does.
func deliverPeerEvent(t *testing.T, wfs *WFS, fake *appendFiler) {
	t.Helper()
	handled, _, _ := wfs.invalidateOpenFileHandle(meta_cache.EntryInvalidation{Path: util.FullPath("/dir/file"), Entry: fake.entry(), TsNs: 5000})
	if !handled {
		t.Fatal("the peer's event did not reach the open handle")
	}
}

func deliverPeerDelete(t *testing.T, wfs *WFS, event *filer_pb.SubscribeMetadataResponse) {
	t.Helper()
	if err := wfs.metaCache.ApplyMetadataResponse(context.Background(), event, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
		t.Fatalf("apply peer event: %v", err)
	}
	wfs.metaCache.WaitForEntryInvalidations()
}

// newMovedBaseAppend opens /dir/file holding firstRecord with O_APPEND, lets
// another mount append peerRecord and delivers its event while the handle is
// clean: the handle takes the peer's entry as its entry and base. The kernel
// keeps the size it cached, so this mount's record is written at the old end,
// over the peer's bytes in the handle's view.
func newMovedBaseAppend(t *testing.T) (*WFS, *FileHandle, *appendFiler) {
	t.Helper()
	wfs := newInvalidateTestWFS(t)
	fake := attachAppendFiler(t, wfs)
	inode := wfs.inodeToPath.Lookup(util.FullPath("/dir/file"), time.Now().Unix(), false, false, 0, false)
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, appendBaseEntry(), 4000, 0, true)
	fh.setAuthoritativeBase(appendBaseEntry())
	t.Cleanup(func() { wfs.ReleaseHandle(fh.fh) })

	peerAppends(fake)
	deliverPeerEvent(t, wfs, fake)
	if got := len(fh.baseEntry.Load().GetChunks()); got != 2 {
		t.Fatalf("base has %d chunks after the peer's event, want 2 (the event moves the base)", got)
	}
	writeOwnRecord(t, fh)
	return wfs, fh, fake
}

// The peer's append reached the handle as an event before its write: its base
// holds the peer's record past the offset the kernel wrote this mount's
// record at. The record is still an append, placed after the peer's, never
// over it.
func TestAppendAfterPeerEventMovedBaseIsPlacedAfterIt(t *testing.T) {
	wfs, fh, fake := newMovedBaseAppend(t)

	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("close = %v, want OK", got)
	}
	if got := fake.creates.Load(); got != 0 {
		t.Fatalf("CreateEntry calls = %d, want 0: the ordinary flush stores the record at the kernel's offset, over the peer's", got)
	}
	if got := fake.appends.Load(); got != 1 {
		t.Fatalf("AppendToEntry calls = %d, want 1", got)
	}
	wantFileOfThreeRecords(t, fh, fake)
}

// writeRecordAt writes rec at offset, the end fh's kernel knows.
func writeRecordAt(t *testing.T, fh *FileHandle, offset int64, rec []byte) {
	t.Helper()
	if _, err := fh.dirtyPages.AddPage(offset, rec, true, time.Now().UnixNano()); err != nil {
		t.Fatalf("AddPage: %v", err)
	}
	fh.UpdateEntry(func(e *filer_pb.Entry) {
		if end := uint64(offset) + uint64(len(rec)); end > e.Attributes.FileSize {
			e.Attributes.FileSize = end
		}
	})
	fh.dirtyMetadata.Store(true)
	fh.dirtyContent = true
}

// peerAppendsRecord lets another mount append rec, stored under fid.
func peerAppendsRecord(fake *appendFiler, fid string, rec []byte) {
	fake.mu.Lock()
	appendChunks(fake.stored, &filer_pb.FileChunk{FileId: fid, Size: uint64(len(rec)), ModifiedTsNs: 3})
	fake.mu.Unlock()
}

// The periodic flush comes before the close. It has the filer append a record that the kernel
// put where the file has a peer's by now, whether the peer's event is here yet or not.
func TestPeriodicFlushKeepsThePeersRecord(t *testing.T) {
	for name, tc := range map[string]struct {
		open  func(t *testing.T) (*WFS, *FileHandle, *appendFiler)
		merge bool
	}{
		"its event moved the base":       {open: newMovedBaseAppend},
		"its event is not here":          {open: func(t *testing.T) (*WFS, *FileHandle, *appendFiler) { return newAppendFlush(t, true) }},
		"its event is not here, merging": {open: func(t *testing.T) (*WFS, *FileHandle, *appendFiler) { return newAppendFlush(t, true) }, merge: true},
	} {
		t.Run(name, func(t *testing.T) {
			wfs, fh, fake := tc.open(t)
			wfs.option.ConcurrentWriteMerge = tc.merge
			if err := fh.dirtyPages.FlushData(); err != nil {
				t.Fatal(err)
			}
			if err := wfs.flushFileMetadata(fh); err != nil {
				t.Fatal(err)
			}
			wantFileOfThreeRecords(t, fh, fake)
			if got := flushAppendHandle(wfs, fh); got != fuse.OK {
				t.Fatalf("close = %v, want OK", got)
			}
			wantFileOfThreeRecords(t, fh, fake)
		})
	}
}

// The answer to the periodic flush's append is lost, and the filer does not take it again:
// the record is given up with nobody to tell. Each O_APPEND open hears of it once, at its
// next fsync or close. Another open does not, nor one made since.
func TestPeriodicFlushThatGivesAnAppendUp(t *testing.T) {
	for _, lookups := range []bool{true, false} {
		t.Run(fmt.Sprintf("the filer answers lookups: %v", lookups), func(t *testing.T) {
			wfs, fh, fake := newMovedBaseAppend(t)
			open := func(appendMode bool) FileHandleId {
				_, id, _, _ := wfs.fhMap.AcquireFileHandle(wfs, fh.inode, nil, 0, 0, appendMode)
				t.Cleanup(func() { wfs.ReleaseHandle(id) })
				return id
			}
			fsync := func(id FileHandleId) fuse.Status {
				return wfs.Fsync(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: fh.inode}, Fh: uint64(id)})
			}
			other, reader := open(true), open(false)
			if err := fh.dirtyPages.FlushData(); err != nil {
				t.Fatal(err)
			}
			fake.dropAppendReply = true
			fake.failLookups.Store(!lookups)
			if err := wfs.flushFileMetadata(fh); err == nil {
				t.Fatal("the periodic flush reports no error")
			}
			fake.dropAppendReply = false
			fake.failLookups.Store(false)
			later := open(true)
			for _, step := range []struct {
				name string
				id   FileHandleId
				want fuse.Status
			}{{"the reader", reader, fuse.OK}, {"the writer", fh.fh, fuse.EIO}, {"the other writer", other, fuse.EIO},
				{"the later open", later, fuse.OK}, {"the writer again", fh.fh, fuse.OK}, {"the other writer again", other, fuse.OK}} {
				if got := fsync(step.id); got != step.want {
					t.Errorf("fsync of %s = %v, want %v", step.name, got, step.want)
				}
			}
			wantFileOfThreeRecords(t, fh, fake)
		})
	}
}

// An append that gives bytes up while an fsync looks for that fails one fsync, not two.
func TestAppendGivenUpIsReportedOnce(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	inode := wfs.inodeToPath.Lookup(util.FullPath("/dir/file"), time.Now().Unix(), false, false, 0, false)
	fh, open, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, appendBaseEntry(), 4000, 0, true)
	t.Cleanup(func() { wfs.ReleaseHandle(open) })
	for round := 0; round < 20000; round++ {
		done := make(chan struct{})
		go func() {
			defer close(done)
			wfs.fhMap.giveUpAppend(fh)
		}()
		reports := 0
		for last := false; ; {
			givenUp := fh.givenUp.Load()
			if wfs.fhMap.takeAppendLost(fh, open, givenUp) {
				reports++
			}
			if last {
				break
			}
			select {
			case <-done:
				last = true
			default:
			}
		}
		if reports != 1 {
			t.Fatalf("round %d: reported %d times, want once", round, reports)
		}
	}
}

// A record is unpublished only if neither the base nor the stored file has it: a periodic
// flush may have stored it, its answer lost.
func TestUnpublishedBelow(t *testing.T) {
	chunk := func(fid string, offset int64) *filer_pb.FileChunk {
		return &filer_pb.FileChunk{FileId: fid, Offset: offset, Size: 10}
	}
	file := func(chunks ...*filer_pb.FileChunk) *filer_pb.Entry {
		return &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{FileSize: uint64(10 * len(chunks))}, Chunks: chunks}
	}
	first, own, later, peer := chunk("1,01637037d6", 0), chunk("2,01637037d6", 10), chunk("3,01637037d6", 20), chunk("4,01637037d6", 10)
	base := file(first)
	for name, tc := range map[string]struct {
		entry, stored *filer_pb.Entry
		want          bool
	}{
		"at the end":                 {file(first, own), base, false},
		"over a peer's":              {file(first, own), file(first, peer), true},
		"stored already":             {file(first, own), file(first, own), false},
		"stored already, and more":   {file(first, own, later), file(first, own), false},
		"appended after a peer's":    {file(first, own), file(first, peer, chunk("2,01637037d6", 20)), true},
		"stored, then a peer's over": {file(first, own, later), file(first, own, chunk("4,01637037d6", 20)), true},
	} {
		if got := unpublishedBelow(tc.entry, base, tc.stored); got != tc.want {
			t.Errorf("%s: %v, want %v", name, got, tc.want)
		}
	}
}

// Without another client's records the periodic flush publishes an append as before.
func TestPeriodicFlushPublishesAnAppendAtTheEnd(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	fake := attachAppendFiler(t, wfs)
	inode := wfs.inodeToPath.Lookup(util.FullPath("/dir/file"), time.Now().Unix(), false, false, 0, false)
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, appendBaseEntry(), 4000, 0, true)
	fh.setAuthoritativeBase(appendBaseEntry())
	t.Cleanup(func() { wfs.ReleaseHandle(fh.fh) })
	writeOwnRecord(t, fh)
	if err := fh.dirtyPages.FlushData(); err != nil {
		t.Fatal(err)
	}
	if err := wfs.flushFileMetadata(fh); err != nil {
		t.Fatal(err)
	}
	if got := fake.entry(); len(got.Chunks) != 2 || got.Attributes.FileSize != uint64(len(firstRecord)+len(ownRecord)) {
		t.Fatalf("stored %v after the periodic flush, want both records", got)
	}
}

// Two of this mount's records with a peer's between them: the first written
// at the end the kernel knew before the peer's event, the second past the
// peer's records the event brought (a gap between the two). One flush places
// both after every peer record, in the order they were written.
func TestAppendRecordsAcrossPeerEventsArePlacedInWriteOrder(t *testing.T) {
	wfs, fh, fake := newMovedBaseAppend(t)
	wfs.option.ConcurrentWriteMerge = true // a dirty handle takes the peer's event too
	if err := fh.dirtyPages.FlushData(); err != nil {
		t.Fatalf("upload the first record: %v", err)
	}
	peerAppendsRecord(fake, "6,01637037d6", peerRecord)
	peerAppendsRecord(fake, "7,01637037d6", peerRecord)
	handled, _, _ := wfs.invalidateOpenFileHandle(meta_cache.EntryInvalidation{Path: util.FullPath("/dir/file"), Entry: fake.entry(), TsNs: 6000})
	if !handled || len(fh.baseEntry.Load().GetChunks()) != 4 {
		t.Fatalf("the peer's second event did not move the dirty handle's base: %v", fh.baseEntry.Load().GetChunks())
	}
	end := int64(fh.GetEntry().GetEntry().GetAttributes().GetFileSize())
	writeRecordAt(t, fh, end, laterRecord)

	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("close = %v, want OK", got)
	}
	if got := fake.creates.Load(); got != 0 {
		t.Fatalf("CreateEntry calls = %d, want 0", got)
	}
	stored := fake.entry()
	want := []string{"4,01637037d6", peerChunkFid, "6,01637037d6", "7,01637037d6", "", ""}
	if len(stored.Chunks) != len(want) {
		t.Fatalf("stored chunks = %v, want %d", stored.Chunks, len(want))
	}
	at := int64(0)
	for i, c := range stored.Chunks {
		if c.Offset != at {
			t.Fatalf("stored chunk %d at %d, want %d: %v", i, c.Offset, at, stored.Chunks)
		}
		at += int64(c.Size)
		if want[i] != "" && c.GetFileIdString() != want[i] {
			t.Fatalf("stored chunk %d is %s, want %s: %v", i, c.GetFileIdString(), want[i], stored.Chunks)
		}
	}
	if stored.Chunks[4].Size != uint64(len(ownRecord)) || stored.Chunks[5].Size != uint64(len(laterRecord)) {
		t.Fatalf("this mount's two records are not last, in order: %v", stored.Chunks)
	}
}

// A handle on the append path whose bytes cannot be an append (here two of
// its chunks overlap: the kernel's end went back) fails the flush; it never
// takes the ordinary flush, which would store them at the kernel's offsets.
func TestAppendThatCannotBePlacedFailsInsteadOfOverwriting(t *testing.T) {
	wfs, fh, fake := newMovedBaseAppend(t)
	if err := fh.dirtyPages.FlushData(); err != nil {
		t.Fatalf("upload: %v", err)
	}
	writeRecordAt(t, fh, int64(len(firstRecord))+4, laterRecord) // over its own first record

	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("close = %v, want EIO", got)
	}
	if got := fake.creates.Load(); got != 0 {
		t.Fatalf("CreateEntry calls = %d, want 0: the ordinary flush overwrites", got)
	}
	if got := fake.appends.Load(); got != 0 {
		t.Fatalf("AppendToEntry calls = %d, want 0", got)
	}
	if !fh.dirtyMetadata.Load() {
		t.Fatal("the handle gave its bytes up")
	}
}

// truncateHandleFile sets the size of fh's file through SetAttr, as
// ftruncate(2) does on this mount.
func truncateHandleFile(t *testing.T, wfs *WFS, fh *FileHandle, size uint64) {
	t.Helper()
	in := &fuse.SetAttrIn{}
	in.NodeId = fh.inode
	in.Valid = fuse.FATTR_SIZE
	in.Size = size
	if st := wfs.SetAttr(nil, in, &fuse.AttrOut{}); st != fuse.OK {
		t.Fatalf("truncate to %d = %v", size, st)
	}
}

// A logger's file truncated in place on this mount (copytruncate): the
// truncate is not a record and publishes through the ordinary flush; the
// handle then appends again, on the base that flush left.
func TestTruncateOfAppendHandleIsPublishedAndHandleAppendsAgain(t *testing.T) {
	wfs, fh, fake := newAppendFlush(t, true)
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("first flush = %v", got)
	}
	appends := fake.appends.Load()

	truncateHandleFile(t, wfs, fh, 0)
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("flush of the truncate = %v, want OK", got)
	}
	if got := fake.entry().GetAttributes().GetFileSize(); got != 0 {
		t.Fatalf("stored size after the truncate = %d, want 0", got)
	}
	if got := fake.appends.Load(); got != appends {
		t.Fatalf("the truncate went through AppendToEntry (%d calls)", got-appends)
	}

	writeRecordAt(t, fh, 0, laterRecord)
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("flush of the record after the truncate = %v, want OK", got)
	}
	if got := fake.appends.Load(); got != appends+1 {
		t.Fatalf("AppendToEntry calls after the truncate = %d, want 1: the handle is an appender again", got-appends)
	}
	stored := fake.entry()
	if len(stored.Chunks) != 1 || stored.Chunks[0].Offset != 0 || stored.Chunks[0].Size != uint64(len(laterRecord)) {
		t.Fatalf("stored chunks = %v, want the one record at 0", stored.Chunks)
	}
}

// After the truncate is published, a peer's append reaches the handle as an
// event and the handle writes at the end its kernel knew: the record is
// placed after the peer's.
func TestAppendAfterPublishedTruncateAndPeerEventIsPlacedAfterIt(t *testing.T) {
	wfs, fh, fake := newAppendFlush(t, true)
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("first flush = %v", got)
	}
	truncateHandleFile(t, wfs, fh, 0)
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("flush of the truncate = %v, want OK", got)
	}
	creates := fake.creates.Load()

	peerAppendsRecord(fake, "6,01637037d6", peerRecord)
	handled, _, _ := wfs.invalidateOpenFileHandle(meta_cache.EntryInvalidation{Path: util.FullPath("/dir/file"), Entry: fake.entry(), TsNs: 9000})
	if !handled {
		t.Fatal("the peer's event did not reach the handle")
	}
	writeRecordAt(t, fh, 0, laterRecord)
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("flush = %v, want OK", got)
	}
	if got := fake.creates.Load(); got != creates {
		t.Fatalf("CreateEntry calls = %d, want none after the truncate's", got-creates)
	}
	stored := fake.entry()
	if len(stored.Chunks) != 2 || stored.Chunks[0].GetFileIdString() != "6,01637037d6" || stored.Chunks[1].Offset != int64(len(peerRecord)) {
		t.Fatalf("stored chunks = %v, want the peer's record then this mount's", stored.Chunks)
	}
}

// A truncate that grows the file, then a record at the new end: the hole is
// the file's (this mount made it), so the flush publishes both through the
// ordinary flush; placing the record at the old end would drop the hole.
func TestGrowingTruncateThenRecordKeepsTheHole(t *testing.T) {
	wfs, fh, fake := newAppendFlush(t, true)
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("first flush = %v", got)
	}
	size := fake.entry().GetAttributes().GetFileSize() + 100
	truncateHandleFile(t, wfs, fh, size)
	writeRecordAt(t, fh, int64(size), laterRecord)
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("flush = %v, want OK", got)
	}
	if got, want := fake.entry().GetAttributes().GetFileSize(), size+uint64(len(laterRecord)); got != want {
		t.Fatalf("stored size = %d, want %d (the hole, then the record)", got, want)
	}
}

// Without O_APPEND a write is not an append, however sequential: the flush is
// the entry-equal commit, refused when the file changed.
func TestWriterWithoutAppendFlagKeepsEntryEqualFlush(t *testing.T) {
	wfs, fh, fake := newAppendFlush(t, false)

	if got := flushAppendHandle(wfs, fh); got == fuse.OK {
		t.Fatal("close = OK, want the refusal the entry-equal commit gives")
	}
	if got := fake.appends.Load(); got != 0 {
		t.Fatalf("AppendToEntry calls = %d, want 0", got)
	}
	if got := fake.creates.Load(); got == 0 {
		t.Fatal("no CreateEntry: the ordinary flush did not run")
	}
}

// The filer stores the append and the reply is lost: the writer gets an
// error, the record is in the file once, and no later flush sends it again.
func TestAppendWithLostReplyIsNeverSentAgain(t *testing.T) {
	wfs, fh, fake := newAppendFlush(t, true)
	fake.dropAppendReply = true

	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("fsync = %v, want EIO: the outcome is not known, and EAGAIN would invite a retry that finds nothing left", got)
	}
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("close after the error = %v, want OK with nothing left to publish", got)
	}
	if got := fake.appends.Load(); got != 1 {
		t.Fatalf("AppendToEntry calls = %d, want 1: a second send places the record twice", got)
	}
	wantFileOfThreeRecords(t, fh, fake)
}

// A filer refuses an append as not its own while the rings disagree, before
// storing anything: the flush sends it again and the record is placed once.
func TestAppendRefusedAsNotWriteOwnerIsSentAgain(t *testing.T) {
	wfs, fh, fake := newAppendFlush(t, true)
	fake.notOwnerFor.Store(1)
	oldSleep := metadataFlushSleep
	metadataFlushSleep = func(context.Context, time.Duration) {}
	t.Cleanup(func() { metadataFlushSleep = oldSleep })

	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("fsync = %v, want OK", got)
	}
	if got := fake.appends.Load(); got != 2 {
		t.Fatalf("AppendToEntry calls = %d, want 2", got)
	}
	wantFileOfThreeRecords(t, fh, fake)
}

// Refused every time, the record stays with the handle for a later flush.
func TestAppendAlwaysRefusedAsNotWriteOwnerKeepsTheRecord(t *testing.T) {
	wfs, fh, fake := newAppendFlush(t, true)
	fake.notOwnerFor.Store(1 << 20)
	oldSleep := metadataFlushSleep
	metadataFlushSleep = func(context.Context, time.Duration) {}
	t.Cleanup(func() { metadataFlushSleep = oldSleep })

	if got := flushAppendHandle(wfs, fh); got == fuse.OK {
		t.Fatal("fsync = OK, want an error")
	}
	if !fh.dirtyMetadata.Load() {
		t.Fatal("the handle gave its bytes up")
	}
	fake.notOwnerFor.Store(0)
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("close = %v, want OK", got)
	}
	wantFileOfThreeRecords(t, fh, fake)
}

// After an append the filer may have placed the record past the offset the
// kernel wrote it at: the kernel's cached pages of the file are dropped, so a
// read through this mount returns the peer's record, then this one.
func TestAppendFlushDropsKernelPages(t *testing.T) {
	wfs, fh, _ := newAppendFlush(t, true)
	dropped := make(chan uint64, 4)
	old := kernelInodeNotify
	kernelInodeNotify = func(_ *fuse.Server, inode uint64, off, _ int64) fuse.Status {
		if off >= 0 {
			dropped <- inode
		}
		return fuse.OK
	}
	t.Cleanup(func() { kernelInodeNotify = old })
	wfs.fuseServer = &fuse.Server{}

	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("close = %v, want OK", got)
	}
	select {
	case inode := <-dropped:
		if inode != fh.inode {
			t.Fatalf("dropped the pages of inode %d, want %d", inode, fh.inode)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the kernel's pages of the file were not dropped")
	}
}

type grantingLockFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
}

func (grantingLockFiler) DistributedLock(ctx context.Context, req *filer_pb.LockRequest) (*filer_pb.LockResponse, error) {
	return &filer_pb.LockResponse{RenewToken: "token", LockOwner: req.Owner}, nil
}

// Under -dlm an O_APPEND open takes the handle lock like any write open, even
// against a filer that checks the append conditions: a truncate, a fallocate,
// a copy_file_range or inline content turns its flush into the ordinary one,
// which only the lock orders after the other mounts' writers. With the lock
// held the flush is the ordinary one.
func TestAppendOpenUnderDlmTakesHandleLock(t *testing.T) {
	wfs, fh, fake := newAppendFlush(t, true)
	wfs.option.DefaultPermissions = true
	filers := wfs.option.FilerAddresses
	startFakeFiler(t, wfs, grantingLockFiler{})
	wfs.lockClient = cluster.NewLockClient(wfs.option.GrpcDialOption, wfs.option.FilerAddresses[0])
	wfs.option.FilerAddresses = filers

	opened, openFh, st := wfs.AcquireHandle(context.Background(), fh.inode, syscall.O_WRONLY|syscall.O_APPEND, 0, 0)
	if st != fuse.OK {
		t.Fatalf("open = %v, want OK", st)
	}
	defer wfs.ReleaseHandle(openFh)
	if opened != fh {
		t.Fatal("the open did not attach to the file's handle")
	}
	if fh.dlmLock.Load() == nil {
		t.Fatal("O_APPEND open under -dlm took no handle lock")
	}
	flushAppendHandle(wfs, fh)
	if n := fake.appends.Load(); n != 0 {
		t.Fatalf("the flush under the handle lock sent %d appends, want the ordinary flush", n)
	}
}

// The reply is lost and the read after it fails too: the handle does not know
// whether its record is in the file. A write after that and a flush, with the
// merge option on, store nothing: the merging flush would place the given-up
// record and the new one at the kernel's offsets, over the peer's record and
// over the placed one.
func TestUnsettledAppendNeverPublishesBelowStoredEnd(t *testing.T) {
	shortFilerRetry(t)
	wfs, fh, fake := newAppendFlush(t, true)
	wfs.option.ConcurrentWriteMerge = true
	fake.dropAppendReply = true
	fake.failLookups.Store(true)

	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("fsync = %v, want EIO", got)
	}
	fake.dropAppendReply = false
	fake.failLookups.Store(false)
	offset := int64(len(firstRecord) + len(ownRecord))
	if _, err := fh.dirtyPages.AddPage(offset, laterRecord, true, time.Now().UnixNano()); err != nil {
		t.Fatalf("AddPage: %v", err)
	}
	fh.dirtyMetadata.Store(true)
	fh.dirtyContent = true

	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("flush after the unknown outcome = %v, want EIO: the bytes written since are given up", got)
	}
	if got := fake.creates.Load(); got != 0 {
		t.Fatalf("CreateEntry calls = %d, want 0: the ordinary flush ran", got)
	}
	if got := fake.appends.Load(); got != 1 {
		t.Fatalf("AppendToEntry calls = %d, want 1", got)
	}
	wantFileOfThreeRecords(t, fh, fake)
	if fh.appendUnsettled {
		t.Fatal("the handle did not adopt the stored entry")
	}
}

// While the stored entry cannot be read, a flush of the unsettled handle fails
// and stores nothing.
func TestUnsettledAppendFailsWhileEntryUnreadable(t *testing.T) {
	shortFilerRetry(t)
	wfs, fh, fake := newAppendFlush(t, true)
	fake.dropAppendReply = true
	fake.failLookups.Store(true)

	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("fsync = %v, want EIO", got)
	}
	if size := fh.GetEntry().GetEntry().GetAttributes().GetFileSize(); size != uint64(len(firstRecord)) {
		t.Fatalf("handle size = %d, want the base's %d: the given-up chunks stayed", size, len(firstRecord))
	}
	if _, err := fh.dirtyPages.AddPage(int64(len(firstRecord)), laterRecord, true, time.Now().UnixNano()); err != nil {
		t.Fatalf("AddPage: %v", err)
	}
	fh.dirtyMetadata.Store(true)
	fh.dirtyContent = true
	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("flush with the entry unreadable = %v, want EIO", got)
	}
	if got := fake.creates.Load() + fake.appends.Load(); got != 1 {
		t.Fatalf("filer writes = %d, want only the first append", got)
	}
}

// Once the stored entry can be read again, the next flush settles the handle
// with nothing written since: until then the handle shows the base and blocks
// a handover, whose flush must not skip it.
func TestUnsettledAppendSettlesOnFlushWithoutWrites(t *testing.T) {
	shortFilerRetry(t)
	wfs, fh, fake := newAppendFlush(t, true)
	fake.dropAppendReply = true
	fake.failLookups.Store(true)

	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("fsync = %v, want EIO", got)
	}
	fake.dropAppendReply = false
	fake.failLookups.Store(false)
	if !wfs.hasUnflushedState(fh) {
		t.Fatal("the unsettled handle has nothing to flush: a handover flush skips it")
	}
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("flush after the filer came back = %v, want OK", got)
	}
	if fh.appendUnsettled {
		t.Fatal("the flush did not settle the handle")
	}
	wantFileOfThreeRecords(t, fh, fake)
	if got := fake.appends.Load(); got != 1 {
		t.Fatalf("AppendToEntry calls = %d, want 1", got)
	}
}

// A file whose content is only in remote storage has no chunk to append
// after: the filer refuses the append with a code the mount reads as an
// unknown outcome. The flush is the ordinary one.
func TestAppendToRemoteOnlyFileTakesOrdinaryFlush(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	fake := attachAppendFiler(t, wfs)
	remoteOnly := func() *filer_pb.Entry {
		e := appendBaseEntry()
		e.Chunks = nil
		e.RemoteEntry = &filer_pb.RemoteEntry{RemoteSize: int64(len(firstRecord))}
		return e
	}
	fake.mu.Lock()
	fake.stored = remoteOnly()
	fake.mu.Unlock()
	inode := wfs.inodeToPath.Lookup(util.FullPath("/dir/file"), time.Now().Unix(), false, false, 0, false)
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, remoteOnly(), 4000, 0, true)
	fh.setAuthoritativeBase(remoteOnly())
	t.Cleanup(func() { wfs.ReleaseHandle(fh.fh) })
	writeOwnRecord(t, fh)

	flushAppendHandle(wfs, fh)
	if got := fake.appends.Load(); got != 0 {
		t.Fatalf("AppendToEntry calls = %d, want 0 for a remote-only file", got)
	}
	if got := fake.creates.Load(); got == 0 {
		t.Fatal("no CreateEntry: the ordinary flush did not run")
	}
}

// Another file takes the name between the append and the read after it: the
// handle does not take it for its own, still reads the record it placed, and
// its next record does not go into the replacement.
func TestAppendDoesNotAdoptReplacementFile(t *testing.T) {
	wfs, fh, fake := newAppendFlush(t, true)
	fake.bareReply, fake.replaceAfterAppend = true, true
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("fsync = %v, want OK: the record was placed", got)
	}
	fake.replaceAfterAppend = false
	held := fh.GetEntry().GetEntry()
	if inode := held.GetAttributes().GetInode(); inode != appendFileInode {
		t.Fatalf("handle inode = %d, want %d: the replacement was adopted", inode, appendFileInode)
	}
	end := int64(len(firstRecord) + len(ownRecord))
	if size := held.GetAttributes().GetFileSize(); size != uint64(end) || len(held.GetChunks()) != 2 {
		t.Fatalf("handle holds %v (size %d), want its base and the record it placed (size %d)", held.GetChunks(), size, end)
	}
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("close without writes = %v, want OK", got)
	}
	writeRecordAt(t, fh, end, laterRecord)
	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("flush with another file at the name = %v, want EIO", got)
	}
	if got := fake.lastAppend.GetExpectedInode(); got != appendFileInode {
		t.Fatalf("later append expected inode %d, want %d", got, appendFileInode)
	}
	if chunks := fake.lastAppend.GetChunks(); len(chunks) != 1 || chunks[0].Size != uint64(len(laterRecord)) {
		t.Fatalf("later append sent %v, want the later record only", chunks)
	}
	if chunks := fake.entry().GetChunks(); len(chunks) != 1 {
		t.Fatalf("the replacement's chunks = %v, want its own only", chunks)
	}
	if !fh.dirtyContent {
		t.Fatal("the refused record's bytes were given up")
	}
}

// The handle saw the peer's record (its kernel wrote over it) and another file
// took the name after the append: the handle reads its record after the
// peer's, where the filer placed it, not at the offset its kernel wrote it at.
func TestAppendToReplacedFileIsReadWhereFilerPlacedIt(t *testing.T) {
	wfs, fh, fake := newMovedBaseAppend(t)
	fake.bareReply, fake.replaceAfterAppend = true, true
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("close = %v, want OK: the record was placed", got)
	}
	held := fh.GetEntry().GetEntry()
	want := []int64{0, int64(len(firstRecord)), int64(len(firstRecord) + len(peerRecord))}
	if len(held.GetChunks()) != len(want) {
		t.Fatalf("handle holds %v, want three records", held.GetChunks())
	}
	for i, c := range held.GetChunks() {
		if c.Offset != want[i] {
			t.Fatalf("handle chunk %d at %d, want %d: %v", i, c.Offset, want[i], held.GetChunks())
		}
	}
	if held.Chunks[1].GetFileIdString() != peerChunkFid {
		t.Fatalf("the peer's record moved: %v", held.GetChunks())
	}
	if size, end := held.GetAttributes().GetFileSize(), uint64(len(firstRecord)+len(peerRecord)+len(ownRecord)); size != end {
		t.Fatalf("handle size = %d, want %d", size, end)
	}
	if !sameChunkIds(fh.baseEntry.Load(), held) {
		t.Fatalf("base %v, want the entry the handle reads", fh.baseEntry.Load().GetChunks())
	}
}

// With the entry in the reply the handle reads its record where the filer placed
// it as well, behind one it has not heard of, though another file has the name.
// Its next record does not go into that.
func TestAppendToReplacedFileIsReadFromTheReply(t *testing.T) {
	wfs, fh, fake := newAppendFlush(t, true)
	fake.replaceAfterAppend = true
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("close = %v, want OK: the record was placed", got)
	}
	fake.replaceAfterAppend = false
	stored := appendBaseEntry()
	appendChunks(stored, &filer_pb.FileChunk{FileId: peerChunkFid, Size: uint64(len(peerRecord)), ModifiedTsNs: 2}, fake.lastAppend.GetChunks()[0])
	held := fh.GetEntry().GetEntry()
	if !sameChunkIds(held, stored) || held.GetAttributes().GetFileSize() != stored.Attributes.FileSize || held.GetAttributes().GetInode() != appendFileInode {
		t.Fatalf("handle holds %v (size %d, inode %d), the filer stored %v", held.GetChunks(), held.GetAttributes().GetFileSize(), held.GetAttributes().GetInode(), stored.Chunks)
	}
	writeRecordAt(t, fh, int64(stored.Attributes.FileSize), laterRecord)
	if got := flushAppendHandle(wfs, fh); got != fuse.EIO {
		t.Fatalf("flush with another file at the name = %v, want EIO", got)
	}
	if chunks := fake.entry().GetChunks(); len(chunks) != 1 {
		t.Fatalf("the replacement's chunks = %v, want its own only", chunks)
	}
}

// A peer's append the handle did not see came before its own and another file
// took the name after it: the append's event brings the entry the filer
// stored, and the handle reads its record where the filer placed it.
func TestAppendToReplacedFileTakesTheAppendsEvent(t *testing.T) {
	wfs, fh, fake := newAppendFlush(t, true)
	fake.bareReply, fake.replaceAfterAppend = true, true
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("close = %v, want OK: the record was placed", got)
	}
	stored := appendBaseEntry()
	appendChunks(stored, &filer_pb.FileChunk{FileId: peerChunkFid, Size: uint64(len(peerRecord)), ModifiedTsNs: 2}, fake.lastAppend.GetChunks()[0])
	if handled, _, _ := wfs.invalidateOpenFileHandle(meta_cache.EntryInvalidation{Path: util.FullPath("/dir/file"), Entry: stored, TsNs: 6000}); !handled {
		t.Fatal("the append's event did not reach the open handle")
	}
	if held := fh.GetEntry().GetEntry(); !sameChunkIds(held, stored) || held.GetAttributes().GetFileSize() != stored.Attributes.FileSize {
		t.Fatalf("handle holds %v (size %d), the filer stored %v", held.GetChunks(), held.GetAttributes().GetFileSize(), stored.Chunks)
	}
}

// A peer makes the file's first hard link between the append and its read
// back. The handle takes the link with the stored entry: its next flush, the
// ordinary one for a linked file, keeps the name on the shared file.
func TestAppendAdoptsHardLinkMadeBeforeReadback(t *testing.T) {
	wfs, fh, fake := newAppendFlush(t, true)
	fake.bareReply, fake.linkAfterAppend = true, true
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("close = %v, want OK", got)
	}
	fake.linkAfterAppend = false
	if id := string(fh.GetEntry().GetEntry().GetHardLinkId()); id != appendHardLinkId {
		t.Fatalf("handle hard link = %q, want %q", id, appendHardLinkId)
	}
	writeRecordAt(t, fh, int64(len(firstRecord)+len(peerRecord)+len(ownRecord)), laterRecord)
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("flush of the linked file = %v, want OK", got)
	}
	if got := fake.creates.Load(); got != 1 {
		t.Fatalf("CreateEntry calls = %d, want 1 (the ordinary flush of a linked file)", got)
	}
	stored := fake.entry()
	if id := string(stored.GetHardLinkId()); id != appendHardLinkId || stored.GetHardLinkCounter() != 2 {
		t.Fatalf("stored hard link = %q (counter %d), want %q (2): the name left the shared file", id, stored.GetHardLinkCounter(), appendHardLinkId)
	}
}

// A peer links the file between the append and its reply, which lacks the link:
// the link's event waits for the flush, and the handle takes the link from it.
func TestAppendReplyDoesNotUndoAHardLink(t *testing.T) {
	wfs, fh, fake := newAppendFlush(t, true)
	fake.linkAfterAppend = true
	delivered := make(chan bool, 1)
	fake.afterAppend = func() {
		linked := meta_cache.EntryInvalidation{Path: util.FullPath("/dir/file"), Entry: fake.entry(), TsNs: appendLogTsNs + 1}
		go func() {
			handled, _, _ := wfs.invalidateOpenFileHandle(linked)
			delivered <- handled
		}()
		select {
		case <-delivered:
			t.Error("the link's event did not wait for the flush")
			delivered <- true
		case <-time.After(50 * time.Millisecond):
		}
	}
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("close = %v, want OK", got)
	}
	if !<-delivered {
		t.Fatal("the link's event did not reach the open handle")
	}
	wantFileOfThreeRecords(t, fh, fake)
	if id := string(fh.GetEntry().GetEntry().GetHardLinkId()); id != appendHardLinkId {
		t.Fatalf("handle hard link = %q, want %q", id, appendHardLinkId)
	}
}

// The read after the append is charged to the flush's budget: a filer that
// does not answer it holds the handle's lock no longer than the budget, and
// the handle is left to settle on the next flush.
func TestAppendReadbackStopsAtFlushBudget(t *testing.T) {
	wfs, fh, fake := newAppendFlush(t, true)
	fake.bareReply = true
	fake.hangLookups.Store(true)
	start := time.Now()
	got := wfs.doFlush(context.Background(), fh, 0, 0, false, time.Second)
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("flush took %v with a one-second budget", elapsed)
	}
	if got != fuse.EIO {
		t.Fatalf("fsync = %v, want EIO", got)
	}
	if !fh.appendUnsettled {
		t.Fatal("the handle was not left to settle")
	}
	fake.hangLookups.Store(false)
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("flush after the filer answered = %v, want OK", got)
	}
	wantFileOfThreeRecords(t, fh, fake)
}

// A write that lands after doFlush uploaded the pages, before the flush takes
// the handle's lock, is still buffered: the append uploads and places it
// instead of waiting out its budget for an upload that never started.
func TestAppendFlushUploadsAWriteThatLandedAfterTheDrain(t *testing.T) {
	wfs, fh, fake := newAppendFlush(t, true)
	publication := &contentPublication{writes: fh.pageWrites.Load()}
	fh.pageWrites.Add(1)

	start := time.Now()
	if err := wfs.flushMetadataToFiler(context.Background(), fh, "/dir", "file", 0, 0, &commitBudget{left: 3 * time.Second}, publication); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("flush took %v: it waited for the buffered write instead of uploading it", took)
	}
	wantFileOfThreeRecords(t, fh, fake)
}

// An ordinary flush published the size of a record still buffered (written
// after its page upload), so the stored entry ends past its chunks. Appending
// after that size would leave the record's bytes a hole: the flush stores the
// record where it was written.
func TestAppendFlushFillsSizePublishedAheadOfItsChunk(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	fake := attachAppendFiler(t, wfs)
	base := appendBaseEntry()
	base.Attributes.FileSize += uint64(len(ownRecord))
	fake.mu.Lock()
	fake.stored = proto.Clone(base).(*filer_pb.Entry)
	fake.mu.Unlock()
	inode := wfs.inodeToPath.Lookup(util.FullPath("/dir/file"), time.Now().Unix(), false, false, 0, false)
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, proto.Clone(base).(*filer_pb.Entry), 4000, 0, true)
	fh.setAuthoritativeBase(base)
	t.Cleanup(func() { wfs.ReleaseHandle(fh.fh) })
	writeOwnRecord(t, fh)

	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("close = %v, want OK", got)
	}
	stored := fake.entry()
	size := uint64(len(firstRecord) + len(ownRecord))
	if stored.Attributes.FileSize != size || len(stored.Chunks) != 2 || stored.Chunks[1].Offset != int64(len(firstRecord)) {
		t.Fatalf("stored size %d chunks %v, want the record at %d and size %d", stored.Attributes.FileSize, stored.Chunks, len(firstRecord), size)
	}
}

// Another mount renames the file to /dir/moved. The event of that comes a little
// later, and the returned channel is closed then.
func (s *appendFiler) renameAway(t *testing.T, wfs *WFS) <-chan struct{} {
	old := s.entry()
	moved := proto.Clone(old).(*filer_pb.Entry)
	moved.Name = "moved"
	s.mu.Lock()
	s.stored = nil
	s.mu.Unlock()
	delivered := make(chan struct{})
	time.AfterFunc(50*time.Millisecond, func() {
		defer close(delivered)
		s.mu.Lock()
		s.stored = moved
		s.mu.Unlock()
		deliverPeerDelete(t, wfs, &filer_pb.SubscribeMetadataResponse{Directory: "/dir", TsNs: 6000, EventNotification: &filer_pb.EventNotification{
			OldEntry: old, NewEntry: moved, NewParentPath: "/dir", Signatures: []int32{77},
		}})
	})
	return delivered
}

// Another mount renames the file around an append. The close waits for the event
// of that. It succeeds with the record in the file, placed before the rename or
// after it: told of an error, the writer would write the record again. Bytes
// given up fail the close, although a flush to the new name would find nothing
// left to store.
func TestAppendAcrossARename(t *testing.T) {
	for _, c := range []struct {
		when string
		hook func(fh *FileHandle, fake *appendFiler, rename func())
		want fuse.Status
	}{
		{"before the append", func(_ *FileHandle, _ *appendFiler, rename func()) { rename() }, fuse.OK},
		{"before the append's reply", func(_ *FileHandle, fake *appendFiler, rename func()) {
			fake.afterAppend = rename
		}, fuse.OK},
		{"before the append is read back", func(_ *FileHandle, fake *appendFiler, rename func()) {
			fake.bareReply, fake.afterAppend = true, rename
		}, fuse.OK},
		{"after an append without an answer", func(_ *FileHandle, fake *appendFiler, rename func()) {
			fake.dropAppendReply, fake.afterLookup = true, rename
		}, fuse.EIO},
		{"after bytes written since such an append", func(fh *FileHandle, fake *appendFiler, rename func()) {
			fh.appendUnsettled, fake.afterLookup = true, rename
		}, fuse.EIO},
	} {
		t.Run(c.when, func(t *testing.T) {
			wfs, fh, fake := newAppendFlush(t, true)
			var delivered <-chan struct{}
			c.hook(fh, fake, func() { delivered = fake.renameAway(t, wfs) })
			code := flushAppendHandle(wfs, fh)
			<-delivered
			if name := fh.FullPath(); code != c.want || name != "/dir/moved" || fh.dirtyMetadata.Load() {
				t.Fatalf("close: %v, want %v; the handle is at %s, with unstored changes %v", code, c.want, name, fh.dirtyMetadata.Load())
			}
			if c.want == fuse.OK {
				wantFileOfThreeRecords(t, fh, fake)
			}
		})
	}
}

// appendEvent is the metadata event of the last append fake stored, logged by
// a filer at tsNs with the signatures the request brought.
func appendEvent(fake *appendFiler, tsNs int64) *filer_pb.SubscribeMetadataResponse {
	fake.mu.Lock()
	signatures := append(slices.Clone(fake.lastAppend.GetSignatures()), 99)
	fake.mu.Unlock()
	return &filer_pb.SubscribeMetadataResponse{Directory: "/dir", TsNs: tsNs, EventNotification: &filer_pb.EventNotification{
		OldEntry: &filer_pb.Entry{Name: "file"}, NewEntry: fake.entry(), NewParentPath: "/dir", Signatures: signatures}}
}

// A log is appended to, rotated away and created again, and the append's event
// arrives only then, from a filer other than the one behind the new file's
// version. Taken for a peer's, it marked the new file's handle deleted, and
// what was written to it after was dropped with close returning success.
func TestDelayedOwnAppendEventLeavesTheNextFileAtItsName(t *testing.T) {
	const crtime = int64(1796392775)
	wfs := newInvalidateTestWFS(t)
	fake := attachAppendFiler(t, wfs)
	path := util.FullPath("/dir/file")
	open := func(entry *filer_pb.Entry, version entryVersion) *FileHandle {
		inode := wfs.inodeToPath.Lookup(path, entry.Attributes.Crtime, false, false, entry.Attributes.Inode, true)
		fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, entry, version.tsNs, version.signature, true)
		fh.setAuthoritativeBase(proto.Clone(entry).(*filer_pb.Entry))
		fh.RememberPath(path)
		return fh
	}

	rotated := appendBaseEntry()
	rotated.Attributes.Crtime = crtime
	fake.stored = proto.Clone(rotated).(*filer_pb.Entry)
	fh := open(rotated, entryVersion{tsNs: 4000})
	writeOwnRecord(t, fh)
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("append to the first file = %v, want OK", got)
	}
	delayed := appendEvent(fake, 4900)
	wfs.ReleaseHandle(fh.fh)
	wfs.inodeToPath.MovePath(path, "/dir/file.1", 0)

	next := appendBaseEntry()
	next.Attributes.Inode, next.Attributes.Crtime = appendFileInode+1, crtime+3
	next.Chunks[0].FileId = "6,01637037d6"
	fake.mu.Lock()
	fake.stored = proto.Clone(next).(*filer_pb.Entry)
	fake.mu.Unlock()
	fh = open(next, entryVersion{tsNs: 6000, signature: 7})
	defer wfs.ReleaseHandle(fh.fh)
	applySubscribed(t, wfs, delayed)

	writeOwnRecord(t, fh)
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("append to the next file = %v, want OK", got)
	}
	if got := len(fake.entry().Chunks); got != 2 {
		t.Fatalf("the next file holds %d chunks, want 2: its record was dropped (handle deleted=%v)", got, fh.isDeleted)
	}
}

// Once an append is closed, a stat answers with the size the filer stored,
// before the append's event and after it: the event is this mount's own and
// refreshes no kernel attributes.
func TestStatAfterAppendShowsStoredSize(t *testing.T) {
	k := newKernelAttrTest(t)
	fake := attachAppendFiler(t, k.wfs)
	if err := k.wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/dir", appendBaseEntry()), 4000); err != nil {
		t.Fatalf("store entry: %v", err)
	}
	fh, _, _, _ := k.wfs.fhMap.AcquireFileHandle(k.wfs, k.inode, appendBaseEntry(), 4000, 0, true)
	fh.setAuthoritativeBase(appendBaseEntry())
	peerAppends(fake)
	writeOwnRecord(t, fh)
	if got := flushAppendHandle(k.wfs, fh); got != fuse.OK {
		t.Fatalf("close = %v, want OK", got)
	}
	k.wfs.ReleaseHandle(fh.fh)

	want := fake.entry().Attributes.FileSize
	if got := k.getAttr().Size; got != want {
		t.Fatalf("size before the append's event = %d, want %d", got, want)
	}
	k.apply(appendEvent(fake, 4900))
	if got := k.getAttr().Size; got != want {
		t.Fatalf("size after the append's event = %d, want %d", got, want)
	}
}

// A lookup without a log position gives the adopted entry no version fence:
// the directory's cache is invalidated instead of overwritten.
func TestAppendLookupWithoutLogPositionInvalidatesCache(t *testing.T) {
	k := newKernelAttrTest(t)
	fake := attachAppendFiler(t, k.wfs)
	fake.bareReply, fake.noLogPosition = true, true
	if err := k.wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/dir", appendBaseEntry()), 4000); err != nil {
		t.Fatalf("store entry: %v", err)
	}
	fh, _, _, _ := k.wfs.fhMap.AcquireFileHandle(k.wfs, k.inode, appendBaseEntry(), 4000, 0, true)
	defer k.wfs.ReleaseHandle(fh.fh)
	fh.setAuthoritativeBase(appendBaseEntry())
	writeOwnRecord(t, fh)
	if got := flushAppendHandle(k.wfs, fh); got != fuse.OK {
		t.Fatalf("flush = %v, want OK", got)
	}
	if k.wfs.inodeToPath.IsChildrenCached(util.FullPath("/dir")) {
		t.Fatalf("/dir still cached after an append adopted without a log position")
	}
}

// An append placed with the lookup after it failing leaves the cache to the
// next lookup: its own event does not reach this mount's subscription.
func TestAppendWithFailedLookupInvalidatesCache(t *testing.T) {
	shortFilerRetry(t)
	k := newKernelAttrTest(t)
	fake := attachAppendFiler(t, k.wfs)
	fake.bareReply = true
	fake.failLookups.Store(true)
	if err := k.wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/dir", appendBaseEntry()), 4000); err != nil {
		t.Fatalf("store entry: %v", err)
	}
	fh, _, _, _ := k.wfs.fhMap.AcquireFileHandle(k.wfs, k.inode, appendBaseEntry(), 4000, 0, true)
	defer k.wfs.ReleaseHandle(fh.fh)
	fh.setAuthoritativeBase(appendBaseEntry())
	writeOwnRecord(t, fh)
	if got := flushAppendHandle(k.wfs, fh); got != fuse.EIO {
		t.Fatalf("flush = %v, want EIO", got)
	}
	if got := fake.appends.Load(); got != 1 {
		t.Fatalf("appends = %d, want 1", got)
	}
	if k.wfs.inodeToPath.IsChildrenCached(util.FullPath("/dir")) {
		t.Fatalf("/dir still cached after an append whose stored entry was not read")
	}
}
