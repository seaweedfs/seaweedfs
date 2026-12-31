package mount

import (
	"bytes"
	"context"
	"reflect"
	"slices"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// lostCreateFiler stores creates as contentFlushConditionFiler does. A create
// it is told to lose is stored and then answered like a dropped connection,
// so the mount sends it again; afterLost runs right after, for another
// client's change. With stalled set, every create fails without a verdict,
// as a filer whose store does not answer.
type lostCreateFiler struct {
	*contentFlushConditionFiler
	lose atomic.Int32
	// keepChannel loses a create's answer as an Unavailable that carries
	// details: retried, but read as the peer answering over a working
	// channel, so the client's cached channel stays on this filer.
	keepChannel  bool
	stalled      atomic.Bool
	stallLookups bool
	// stallFirstLookup stalls one lookup, as a filer that answers again
	// after a pause.
	stallFirstLookup atomic.Bool
	// refuseLookups is how many lookups fail at once, as while a filer or the
	// load balancer in front of it restarts.
	refuseLookups atomic.Int32
	afterLost     func(s *lostCreateFiler)
	// afterLookup runs after a lookup is answered.
	afterLookup func(s *lostCreateFiler)
	// afterAnswered runs before a stored create is answered.
	afterAnswered func(s *lostCreateFiler)
	creates       atomic.Int32
	lookups       atomic.Int32
}

func (s *lostCreateFiler) CreateEntry(ctx context.Context, r *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	s.creates.Add(1)
	if s.stalled.Load() {
		return nil, status.Error(codes.Internal, "store stalled")
	}
	resp, err := s.contentFlushConditionFiler.CreateEntry(ctx, r)
	if err == nil && resp.GetError() == "" && s.lose.Add(-1) >= 0 {
		if s.afterLost != nil {
			s.afterLost(s)
		}
		if s.keepChannel {
			st, err := status.New(codes.Unavailable, "answer lost after commit").WithDetails(&errdetails.ErrorInfo{Reason: "ANSWER_LOST"})
			if err != nil {
				return nil, err
			}
			return nil, st.Err()
		}
		return nil, status.Error(codes.Unavailable, "connection lost after commit")
	}
	if err == nil && resp.GetError() == "" && s.afterAnswered != nil {
		s.afterAnswered(s)
	}
	return resp, err
}

func (s *lostCreateFiler) LookupDirectoryEntry(ctx context.Context, r *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	s.lookups.Add(1)
	if s.stallLookups || s.stallFirstLookup.CompareAndSwap(true, false) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if s.refuseLookups.Add(-1) >= 0 {
		return nil, status.Error(codes.Unavailable, "connection refused")
	}
	resp, err := s.contentFlushConditionFiler.LookupDirectoryEntry(ctx, r)
	if err == nil && s.afterLookup != nil {
		s.afterLookup(s)
	}
	return resp, err
}

// newLostCreateFiler serves store, which other fake filers may share as the
// filers of one cluster share theirs.
func newLostCreateFiler(store *contentFlushConditionFiler) *lostCreateFiler {
	if store == nil {
		store = &contentFlushConditionFiler{}
	}
	return &lostCreateFiler{contentFlushConditionFiler: store}
}

// put replaces what the filer stores, as another client's write does.
func (s *lostCreateFiler) put(entry *filer_pb.Entry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.entry = entry
}

func (s *lostCreateFiler) stored() *filer_pb.Entry {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.entry == nil {
		return nil
	}
	return proto.Clone(s.entry).(*filer_pb.Entry)
}

func lostCreateChunk(key uint64) *filer_pb.FileChunk {
	return &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 7, FileKey: key, Cookie: 1}, Offset: int64(key-1) * 100, Size: 100, ModifiedTsNs: int64(key)}
}

// newLostCreate opens an unpublished create of /file on a mount whose root is
// listed, with the local placeholder Create leaves (no content yet), and
// gives the handle the chunks or inline content it is about to publish.
func newLostCreate(t *testing.T, fake filer_pb.SeaweedFilerServer, chunks []*filer_pb.FileChunk, content []byte) (*WFS, *FileHandle) {
	t.Helper()
	wfs := newInvalidateTestWFS(t)
	wfs.filerCallTimeout = 200 * time.Millisecond
	startFakeFiler(t, wfs, fake)
	wfs.inodeToPath.MarkChildrenCached("/")
	fh, _ := openUnpublishedCreate(t, wfs, util.FullPath("/file"), nil)
	placeholder := proto.Clone(fh.GetEntry().GetEntry()).(*filer_pb.Entry)
	if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/", placeholder), 0); err != nil {
		t.Fatalf("insert placeholder: %v", err)
	}
	fh.UpdateEntry(func(e *filer_pb.Entry) {
		e.Chunks = chunks
		e.Content = content
		e.Attributes.FileSize = uint64(len(content))
		if len(chunks) > 0 {
			e.Attributes.FileSize = filer.TotalSize(chunks)
		}
	})
	return wfs, fh
}

// requirePublished checks that the flush published the handle's entry: the
// filer holds its chunks and size, the handle took that entry as its base and
// is clean, and the mount's own view shows the file whole, not the empty
// placeholder of the create.
func requirePublished(t *testing.T, wfs *WFS, fake *lostCreateFiler, fh *FileHandle, chunks []*filer_pb.FileChunk, size uint64) {
	t.Helper()
	stored := fake.stored()
	if stored == nil {
		t.Fatal("nothing stored")
	}
	content := fh.GetEntry().GetEntry().Content
	if !bytes.Equal(stored.Content, content) {
		t.Fatalf("stored content %q, want %q", stored.Content, content)
	}
	if got, want := referenceCounts(stored.Chunks), referenceCounts(chunks); !reflect.DeepEqual(got, want) {
		t.Fatalf("stored chunks %v, want %v", got, want)
	}
	if stored.Attributes.FileSize != size {
		t.Fatalf("stored size %d, want %d", stored.Attributes.FileSize, size)
	}
	if base := fh.baseEntry.Load(); base == nil || base.Attributes.FileSize != size {
		t.Fatalf("handle base %v, want the published entry", base)
	}
	if fh.dirtyMetadata.Load() {
		t.Fatal("the handle is still dirty")
	}
	local, _, err := wfs.metaCache.FindEntry(context.Background(), util.FullPath("/file"))
	if err != nil || local == nil {
		t.Fatalf("local view of /file: %v", err)
	}
	if local.FileSize != size || !bytes.Equal(local.Content, content) {
		t.Fatalf("local view of /file has size %d and content %q, want %d and %q", local.FileSize, local.Content, size, content)
	}
}

// The filer stores the create and its answer is lost; the mount sends it
// again and is refused over the entry it stored itself. The create happened:
// close succeeds, and the mount shows the file whole.
func TestCreateWhoseAnswerWasLostSucceeds(t *testing.T) {
	for _, tc := range []struct {
		name    string
		chunks  []*filer_pb.FileChunk
		content []byte
	}{
		{"chunks", []*filer_pb.FileChunk{lostCreateChunk(1), lostCreateChunk(2)}, nil},
		{"inline content", nil, []byte("generation")},
		{"empty, as touch leaves it", nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := newLostCreateFiler(nil)
			fake.lose.Store(1)
			wfs, fh := newLostCreate(t, fake, tc.chunks, tc.content)
			size := fh.GetEntry().GetEntry().Attributes.FileSize

			if code := wfs.doFlush(context.Background(), fh, 0, 0, false, 0); code != fuse.OK {
				t.Fatalf("flush = %v, want OK: the first send stored the create", code)
			}
			if got := fake.creates.Load(); got != 3 {
				t.Fatalf("creates sent = %d, want 3 (lost, refused, published over it)", got)
			}
			requirePublished(t, wfs, fake, fh, tc.chunks, size)
		})
	}
}

// The filer stores the create and answers in time, but the mount reads the
// answer only after the attempt's deadline, which drops it. The walk sends
// the create again and is refused over the entry the first send stored.
func TestCreateWhoseAnswerTheDeadlineDroppedSucceeds(t *testing.T) {
	fake := newLostCreateFiler(nil)
	chunks := []*filer_pb.FileChunk{lostCreateChunk(1)}
	wfs, fh := newLostCreate(t, fake, chunks, nil)
	// The mount releases a chunk's proof once it reads a create's answer:
	// the proofs' lock holds the answer past the deadline.
	wfs.option.FilerTokenSource = func(context.Context) (security.EncodedJwt, error) { return "", nil }
	wfs.chunkProofs = newChunkProofs(chunkProofLimit)
	wfs.chunkProofs.held[chunks[0].GetFileIdString()] = chunkProof{auth: "proof"}
	var held atomic.Bool
	fake.afterAnswered = func(*lostCreateFiler) {
		if held.CompareAndSwap(false, true) {
			wfs.chunkProofs.mu.Lock()
			time.AfterFunc(wfs.filerCallTimeout*3/2, wfs.chunkProofs.mu.Unlock)
		}
	}

	if code := wfs.doFlush(context.Background(), fh, 0, 0, false, 0); code != fuse.OK {
		t.Fatalf("flush = %v, want OK: the first send stored the create", code)
	}
	if got := fake.creates.Load(); got != 3 {
		t.Fatalf("creates sent = %d, want 3 (answer dropped, refused, published over it)", got)
	}
	requirePublished(t, wfs, fake, fh, chunks, filer.TotalSize(chunks))
}

// The flush whose create was stored and lost failed (the filer stopped
// answering), and a later flush, Release's say, is refused at once. The
// handle remembers what the failed flush sent: the entry is its own, also
// when the handle has written more since.
func TestCreateWhoseAnswerWasLostInAnEarlierFlushSucceeds(t *testing.T) {
	for _, more := range []bool{false, true} {
		t.Run(map[bool]string{false: "nothing written since", true: "written since"}[more], func(t *testing.T) {
			first := []*filer_pb.FileChunk{lostCreateChunk(1), lostCreateChunk(2)}
			fake := newLostCreateFiler(nil)
			fake.lose.Store(1)
			fake.afterLost = func(s *lostCreateFiler) { s.stalled.Store(true) }
			wfs, fh := newLostCreate(t, fake, first, nil)

			if code := wfs.doFlush(context.Background(), fh, 0, 0, false, 0); code == fuse.OK {
				t.Fatal("the first flush succeeded; the test needs it to fail after its lost create")
			}
			fake.stalled.Store(false)
			chunks := first
			if more {
				chunks = append(append([]*filer_pb.FileChunk{}, first...), lostCreateChunk(3))
				fh.UpdateEntry(func(e *filer_pb.Entry) {
					e.Chunks = chunks
					e.Attributes.FileSize = filer.TotalSize(chunks)
				})
			}
			size := fh.GetEntry().GetEntry().Attributes.FileSize
			fh.dirtyMetadata.Store(true)

			if code := wfs.doFlush(context.Background(), fh, 0, 0, false, 0); code != fuse.OK {
				t.Fatalf("second flush = %v, want OK: the first flush stored the create", code)
			}
			requirePublished(t, wfs, fake, fh, chunks, size)
		})
	}
}

// Flushes of more data each failed while the filer did not answer, one of
// them after the filer stored its create and lost the answer. Each failed
// flush retries its send. The handle still knows the stored send when the
// filer answers again, unless a peer changed it since.
func TestCreateWhoseAnswerWasLostAmongFailedFlushesSucceeds(t *testing.T) {
	oldSleep := metadataFlushSleep
	metadataFlushSleep = func(context.Context, time.Duration) {}
	t.Cleanup(func() { metadataFlushSleep = oldSleep })
	hidden := lostCreateChunk(1)
	hidden.Fid.FileKey, hidden.ModifiedTsNs = 50, 0
	for _, tc := range []struct {
		name              string
		storedBy, flushes int
		first             []*filer_pb.FileChunk
		// since changes what the filer stored, keeping its attributes.
		since   func(e *filer_pb.Entry)
		refused bool
	}{
		{name: "by the first flush", storedBy: 0, flushes: maxFailedFolds + 1},
		{name: "by a later flush", storedBy: 1, flushes: 3},
		{name: "by a flush the newest pushed out", storedBy: 1, flushes: maxFailedFolds + 1},
		{name: "by a flush the newest pushed out, rewritten by a peer since", storedBy: 1, flushes: maxFailedFolds + 1,
			since: func(e *filer_pb.Entry) { e.Chunks[0].Fid.FileKey = 66 }, refused: true},
		{name: "by a flush the newest pushed out, a chunk cut by a peer since", storedBy: 1, flushes: maxFailedFolds + 1,
			since: func(e *filer_pb.Entry) { e.Chunks = e.Chunks[1:] }, refused: true},
		{name: "by a flush the newest pushed out, a chunk moved by a peer since", storedBy: 1, flushes: maxFailedFolds + 1,
			since: func(e *filer_pb.Entry) { e.Chunks[0].Offset += 10 }, refused: true},
		{name: "by a flush the newest pushed out, a hidden chunk dropped by the filer", storedBy: 1, flushes: maxFailedFolds + 1,
			first: []*filer_pb.FileChunk{hidden, lostCreateChunk(1)},
			since: func(e *filer_pb.Entry) {
				e.Chunks = slices.DeleteFunc(e.Chunks, func(c *filer_pb.FileChunk) bool { return c.Fid.FileKey == hidden.Fid.FileKey })
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			chunks := []*filer_pb.FileChunk{lostCreateChunk(1)}
			if tc.first != nil {
				chunks = tc.first
			}
			fake := newLostCreateFiler(nil)
			fake.stalled.Store(true)
			fake.afterLost = func(s *lostCreateFiler) {
				s.stalled.Store(true)
				if tc.since != nil {
					s.mu.Lock()
					defer s.mu.Unlock()
					s.entry = proto.Clone(s.entry).(*filer_pb.Entry)
					tc.since(s.entry)
				}
			}
			wfs, fh := newLostCreate(t, fake, chunks, nil)
			for flush := 0; flush < tc.flushes; flush++ {
				if flush > 0 {
					chunks = append(chunks[:len(chunks):len(chunks)], lostCreateChunk(uint64(len(chunks)+1)))
					fh.UpdateEntry(func(e *filer_pb.Entry) {
						e.Chunks = chunks
						e.Attributes.FileSize = filer.TotalSize(chunks)
					})
					fh.dirtyMetadata.Store(true)
				}
				if flush == tc.storedBy {
					fake.lose.Store(1)
					fake.stalled.Store(false)
				}
				if code := wfs.doFlush(context.Background(), fh, 0, 0, false, 0); code == fuse.OK {
					t.Fatalf("flush %d succeeded; the test needs it to fail", flush)
				}
			}
			fake.stalled.Store(false)
			fh.dirtyMetadata.Store(true)

			code := wfs.doFlush(context.Background(), fh, 0, 0, false, 0)
			if tc.refused {
				if code == fuse.OK || fh.baseEntry.Load() != nil {
					t.Fatalf("flush = %v over a peer's change %v", code, fake.stored())
				}
				return
			}
			if code != fuse.OK {
				t.Fatalf("flush = %v, want OK: flush %d stored the create", code, tc.storedBy)
			}
			// The flush drops a hidden chunk from the handle as it sends it.
			chunks = slices.DeleteFunc(slices.Clone(chunks), func(c *filer_pb.FileChunk) bool { return c == hidden })
			requirePublished(t, wfs, fake, fh, chunks, filer.TotalSize(chunks))
		})
	}
}

// Whatever does not prove the stored entry the handle's keeps the refusal.
func TestCreateWhoseAnswerWasLostKeepsTheRefusalWithoutProof(t *testing.T) {
	mine := []*filer_pb.FileChunk{lostCreateChunk(1), lostCreateChunk(2)}
	for _, tc := range []struct {
		name    string
		content []byte
		// replace turns what the lost create stored into another client's
		// file before the mount sends the create again.
		replace func(stored *filer_pb.Entry)
	}{
		{name: "another file", replace: func(e *filer_pb.Entry) {
			e.Attributes.Inode++
			e.Chunks = []*filer_pb.FileChunk{lostCreateChunk(9)}
		}},
		{name: "another creation time", replace: func(e *filer_pb.Entry) { e.Attributes.Crtime++ }},
		// The same path in the same second gives the same inode and
		// creation time; a chunk the handle never sent is another's.
		{name: "a chunk the handle never sent", replace: func(e *filer_pb.Entry) {
			e.Chunks = append(e.Chunks, lostCreateChunk(9))
		}},
		{name: "other inline content of the same size", content: []byte("mine"), replace: func(e *filer_pb.Entry) {
			e.Content = []byte("mind")
		}},
		{name: "a directory", replace: func(e *filer_pb.Entry) { e.IsDirectory = true }},
		// The create landed and another client changed the file since: the
		// handle's entry must not be published over the change.
		{name: "a peer's rewrite in place since, same size and second", replace: func(e *filer_pb.Entry) {
			rewritten := lostCreateChunk(2)
			rewritten.Fid.FileKey = 66
			e.Chunks = []*filer_pb.FileChunk{e.Chunks[0], rewritten}
		}},
		{name: "a peer's chmod since", replace: func(e *filer_pb.Entry) { e.Attributes.FileMode = 0o600 }},
		{name: "a peer's chmod to the same mode since", replace: func(e *filer_pb.Entry) {
			e.Attributes.Ctime, e.Attributes.CtimeNs = e.Attributes.Mtime+1, 5
		}},
		{name: "a peer's truncate since", replace: func(e *filer_pb.Entry) {
			e.Chunks = e.Chunks[:1]
			e.Attributes.FileSize = filer.TotalSize(e.Chunks)
			e.Attributes.Mtime++
		}},
		{name: "a peer's utimes since", replace: func(e *filer_pb.Entry) { e.Attributes.Mtime += 60 }},
		{name: "a peer's utimes since, within the second", replace: func(e *filer_pb.Entry) { e.Attributes.MtimeNs += 1000 }},
		{name: "a peer's xattr since", replace: func(e *filer_pb.Entry) {
			e.Extended = map[string][]byte{"xattr-user.tag": []byte("theirs")}
		}},
		// S3 tagging changes no time.
		{name: "an S3 tag since", replace: func(e *filer_pb.Entry) {
			e.Extended = map[string][]byte{"X-Amz-Tagging-team": []byte("theirs")}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := newLostCreateFiler(nil)
			fake.lose.Store(1)
			fake.afterLost = func(s *lostCreateFiler) {
				s.mu.Lock()
				defer s.mu.Unlock()
				s.entry = proto.Clone(s.entry).(*filer_pb.Entry)
				tc.replace(s.entry)
			}
			chunks := mine
			if tc.content != nil {
				chunks = nil
			}
			wfs, fh := newLostCreate(t, fake, chunks, tc.content)

			if code := wfs.doFlush(context.Background(), fh, 0, 0, false, 0); code == fuse.OK {
				t.Fatalf("flush = OK over another client's entry %v", fake.stored())
			}
			if fh.baseEntry.Load() != nil {
				t.Fatal("the handle took another client's entry as its base")
			}
		})
	}
}

// The filer holds the create's chunks in a manifest: one of its own, read to
// prove the entry the create's, or another file's, which nothing reads.
func TestCreateWhoseAnswerWasLostReadsOnlyItsOwnManifests(t *testing.T) {
	for _, other := range []bool{false, true} {
		t.Run(map[bool]string{false: "its own", true: "another file's"}[other], func(t *testing.T) {
			chunks := []*filer_pb.FileChunk{lostCreateChunk(1), lostCreateChunk(2)}
			manifest := lostCreateChunk(9)
			manifest.IsChunkManifest, manifest.Offset, manifest.Size = true, 0, 200
			saved := truncateManifestResolver
			t.Cleanup(func() { truncateManifestResolver = saved })
			var reads atomic.Int32
			truncateManifestResolver = func(context.Context, *WFS, *filer_pb.FileChunk) ([]*filer_pb.FileChunk, error) {
				reads.Add(1)
				return chunks, nil
			}
			fake := newLostCreateFiler(nil)
			fake.lose.Store(1)
			fake.afterLost = func(s *lostCreateFiler) {
				s.mu.Lock()
				defer s.mu.Unlock()
				s.entry = proto.Clone(s.entry).(*filer_pb.Entry)
				s.entry.Chunks = []*filer_pb.FileChunk{manifest}
				if other {
					s.entry.Attributes.Inode++
				}
			}
			wfs, fh := newLostCreate(t, fake, chunks, nil)

			code := wfs.doFlush(context.Background(), fh, 0, 0, false, 0)
			if other {
				if code == fuse.OK || reads.Load() != 0 {
					t.Fatalf("flush = %v after %d manifest reads, want the refusal and no read", code, reads.Load())
				}
				return
			}
			if code != fuse.OK || reads.Load() != 1 {
				t.Fatalf("flush = %v after %d manifest reads, want OK after one", code, reads.Load())
			}
			requirePublished(t, wfs, fake, fh, chunks, filer.TotalSize(chunks))
		})
	}
}

// A send past maxFailedFolds keeps no fold in the mark. Pushed out of the kept
// sends, the entry it stored is still the create's own, read through its
// manifest; one whose manifest holds a peer's change is not.
func TestCreateWhoseAnswerWasLostPastTheFoldCapSucceeds(t *testing.T) {
	for _, moved := range []bool{false, true} {
		t.Run(map[bool]string{false: "unchanged", true: "a chunk in its manifest moved by a peer"}[moved], func(t *testing.T) {
			testCreateWhoseAnswerWasLostPastTheFoldCap(t, moved)
		})
	}
}

func testCreateWhoseAnswerWasLostPastTheFoldCap(t *testing.T, moved bool) {
	members := []*filer_pb.FileChunk{lostCreateChunk(1), lostCreateChunk(2)}
	manifestOf := func(key uint64) *filer_pb.FileChunk {
		m := lostCreateChunk(key)
		m.IsChunkManifest, m.Offset, m.Size = true, 0, 200
		return m
	}
	held := members
	if moved {
		held = []*filer_pb.FileChunk{members[0], proto.Clone(members[1]).(*filer_pb.FileChunk)}
		held[1].Offset -= 10
	}
	saved := truncateManifestResolver
	t.Cleanup(func() { truncateManifestResolver = saved })
	truncateManifestResolver = func(context.Context, *WFS, *filer_pb.FileChunk) ([]*filer_pb.FileChunk, error) {
		return held, nil
	}
	fake := newLostCreateFiler(nil)
	wfs, fh := newLostCreate(t, fake, members, nil)
	send := func(n int64, chunks ...*filer_pb.FileChunk) *filer_pb.Entry {
		e := proto.Clone(fh.GetEntry().GetEntry()).(*filer_pb.Entry)
		e.Chunks, e.Attributes.Mtime = chunks, n
		return e
	}
	foldOf := func(m *filer_pb.FileChunk) *chunkFold {
		return &chunkFold{manifests: map[string]bool{contentChunkKey(m): true}, members: members}
	}
	for i := range maxFailedFolds {
		m := manifestOf(uint64(20 + i))
		fh.noteFailedFlush(foldOf(m), members, send(int64(i), m))
	}
	manifest := manifestOf(9)
	stored := send(maxFailedFolds, manifest)
	fh.noteFailedFlush(foldOf(manifest), members, stored)
	for i := range 3 {
		fh.noteFailedFlush(nil, members, send(int64(maxFailedFolds+1+i), members...))
	}
	if !slices.ContainsFunc(fh.markSince(nil).bareSends, func(s bareSend) bool { return s.entry.Attributes.Mtime == maxFailedFolds }) {
		t.Fatal("the stored send is not among those kept without chunks")
	}
	fake.put(stored)
	fh.dirtyMetadata.Store(true)

	code := wfs.doFlush(context.Background(), fh, 0, 0, false, 0)
	if moved {
		if code == fuse.OK || fh.baseEntry.Load() != nil {
			t.Fatalf("flush = %v over a peer's change %v", code, fake.stored())
		}
		return
	}
	if code != fuse.OK {
		t.Fatalf("flush = %v over the entry a send of the create stored", code)
	}
	requirePublished(t, wfs, fake, fh, members, filer.TotalSize(members))
}

// One Service address, a filer per connection. The create's answer is lost
// on the filer that stored it, and the cached channel stays on that filer: it
// answers the retry, but no lookup since. The lookup runs on connections of
// its own, and the next one reaches a filer that answers.
func TestCreateWhoseAnswerWasLostBehindOneServiceAddress(t *testing.T) {
	store := &contentFlushConditionFiler{}
	stalled, healthy := newLostCreateFiler(store), newLostCreateFiler(store)
	stalled.lose.Store(1)
	stalled.keepChannel = true
	stalled.stallLookups = true
	chunks := []*filer_pb.FileChunk{lostCreateChunk(1), lostCreateChunk(2)}
	wfs, fh := newLostCreate(t, stalled, chunks, nil)
	wfs.option.FilerAddresses = []pb.ServerAddress{roundRobinProxy(t, listenFiler(t, stalled), listenFiler(t, healthy))}
	size := fh.GetEntry().GetEntry().Attributes.FileSize

	if code := wfs.doFlush(context.Background(), fh, 0, 0, false, 0); code != fuse.OK {
		t.Fatalf("flush = %v, want OK", code)
	}
	if stalled.creates.Load() < 2 || healthy.creates.Load() != 0 || healthy.lookups.Load() == 0 {
		t.Fatalf("creates on the stalled filer %d and on the healthy one %d, lookups on the healthy one %d: the test did not run the path it models",
			stalled.creates.Load(), healthy.creates.Load(), healthy.lookups.Load())
	}
	requirePublished(t, wfs, stalled, fh, chunks, size)
}

// A close's commit budget is what the lookup has left after the lost answer
// and the resend, here less than one call bound. The lookup splits what
// remains over its attempts, so a new connection that reaches a filer still
// answers in time after one that reached a stalled filer.
func TestCreateWhoseAnswerWasLostFitsItsLookupInTheFlushBudget(t *testing.T) {
	store := &contentFlushConditionFiler{}
	stalled, lookupStalled, healthy := newLostCreateFiler(store), newLostCreateFiler(store), newLostCreateFiler(store)
	stalled.lose.Store(1)
	stalled.keepChannel = true
	stalled.stallLookups = true
	lookupStalled.stallLookups = true
	chunks := []*filer_pb.FileChunk{lostCreateChunk(1)}
	wfs, fh := newLostCreate(t, stalled, chunks, nil)
	wfs.filerCallTimeout = 2 * time.Second
	wfs.option.FilerAddresses = []pb.ServerAddress{roundRobinProxy(t, listenFiler(t, stalled), listenFiler(t, lookupStalled), listenFiler(t, healthy))}

	// The resend waits RetryOnError's first second; 1.2 s of the budget
	// remain for the lookup, less than the 2 s call bound.
	if code := wfs.doFlush(context.Background(), fh, 0, 0, false, 2200*time.Millisecond); code != fuse.OK {
		t.Fatalf("flush = %v, want OK within the budget", code)
	}
	if lookupStalled.lookups.Load() == 0 || healthy.lookups.Load() == 0 {
		t.Fatalf("lookups on the stalled filer %d, on the healthy one %d: the test did not run the path it models", lookupStalled.lookups.Load(), healthy.lookups.Load())
	}
	requirePublished(t, wfs, stalled, fh, chunks, filer.TotalSize(chunks))
}

// Each of three filer addresses stalls its first lookup and answers the next.
// A walk over them takes no more than an attempt's share of the lookup's time,
// so a second attempt still runs and reaches a filer that answers now.
func TestCreateWhoseAnswerWasLostAsksEachFilerAgain(t *testing.T) {
	store := &contentFlushConditionFiler{}
	filers := []*lostCreateFiler{newLostCreateFiler(store), newLostCreateFiler(store), newLostCreateFiler(store)}
	filers[0].lose.Store(1)
	chunks := []*filer_pb.FileChunk{lostCreateChunk(1)}
	wfs, fh := newLostCreate(t, filers[0], chunks, nil)
	wfs.option.FilerAddresses = nil
	for _, f := range filers {
		f.stallFirstLookup.Store(true)
		wfs.option.FilerAddresses = append(wfs.option.FilerAddresses, listenFiler(t, f))
	}

	if code := wfs.doFlush(context.Background(), fh, 0, 0, false, 0); code != fuse.OK {
		t.Fatalf("flush = %v, want OK", code)
	}
	for i, f := range filers {
		if f.stallFirstLookup.Load() {
			t.Fatalf("filer %d stalled no lookup: the test did not run the path it models", i)
		}
	}
	requirePublished(t, wfs, filers[0], fh, chunks, filer.TotalSize(chunks))
}

// What lost the create's answer goes on for a moment and turns the lookups away
// at once. They are spread over that time instead of being used up in it.
func TestCreateWhoseAnswerWasLostOutlastsAShortOutage(t *testing.T) {
	fake := newLostCreateFiler(nil)
	fake.lose.Store(1)
	fake.refuseLookups.Store(8)
	chunks := []*filer_pb.FileChunk{lostCreateChunk(1)}
	wfs, fh := newLostCreate(t, fake, chunks, nil)
	wfs.filerCallTimeout = 2 * time.Second

	if code := wfs.doFlush(context.Background(), fh, 0, 0, false, 0); code != fuse.OK {
		t.Fatalf("flush = %v, want OK", code)
	}
	if got := fake.lookups.Load(); got != 9 {
		t.Fatalf("lookups = %d, want 8 turned away and the one that was answered", got)
	}
	requirePublished(t, wfs, fake, fh, chunks, filer.TotalSize(chunks))
}

// A create refused at its first send never reached the filer: the entry is
// another's whatever it looks like, and nothing is looked up.
func TestCreateRefusedWithoutALostAnswerLooksNothingUp(t *testing.T) {
	fake := newLostCreateFiler(nil)
	wfs, fh := newLostCreate(t, fake, nil, nil)
	fh.createFlags = syscall.O_CREAT | syscall.O_EXCL // no other would do
	// An empty file at the same path from the same second: it would pass for
	// the handle's by its identity.
	lookalike := proto.Clone(fh.GetEntry().GetEntry()).(*filer_pb.Entry)
	fake.put(lookalike)

	if code := wfs.doFlush(context.Background(), fh, 0, 0, false, 0); code == fuse.OK {
		t.Fatal("flush = OK over an entry no send of this create stored")
	}
	if got := fake.lookups.Load(); got != 0 {
		t.Fatalf("lookups = %d, want none", got)
	}
}

// A filer that does not answer the lookup keeps the refusal, within the
// lookup's bound.
func TestCreateWhoseAnswerWasLostKeepsTheRefusalWhenNoFilerAnswers(t *testing.T) {
	fake := newLostCreateFiler(nil)
	fake.stallLookups = true
	fake.lose.Store(1)
	wfs, fh := newLostCreate(t, fake, []*filer_pb.FileChunk{lostCreateChunk(1)}, nil)
	start := time.Now()
	if code := wfs.doFlush(context.Background(), fh, 0, 0, false, 0); code == fuse.OK {
		t.Fatal("flush = OK although no filer answered the lookup")
	}
	// The resend after the lost answer waits a second in RetryOnError; the
	// lookup adds at most askAgainAttempts call bounds.
	if elapsed, bound := time.Since(start), 6*time.Second+askAgainAttempts*wfs.filerCallTimeout; elapsed > bound {
		t.Fatalf("flush took %v, want at most %v", elapsed, bound)
	}
}

func TestStoredBySend(t *testing.T) {
	sent := &filer_pb.Entry{Name: "f", Chunks: []*filer_pb.FileChunk{lostCreateChunk(1), lostCreateChunk(2)},
		Extended:   map[string][]byte{"xattr-user.a": []byte("1")},
		Attributes: &filer_pb.FuseAttributes{Inode: 42, Crtime: 7, Mtime: 8, FileMode: 0o644, Uid: 2000, Gid: 20, FileSize: 200}}
	with := func(edit func(*filer_pb.Entry)) *filer_pb.Entry {
		e := proto.Clone(sent).(*filer_pb.Entry)
		if edit != nil {
			edit(e)
		}
		return e
	}
	for _, tc := range []struct {
		name   string
		stored *filer_pb.Entry
		want   bool
	}{
		{"what was sent", with(nil), true},
		{"as the filer stores it", filer.FromPbEntry("/", sent).ToProtoEntry(), true},
		{"with the filer's stamps", with(func(e *filer_pb.Entry) {
			e.CommitTsNs = 99
			// The filer takes the mtime for a ctime a create does not send.
			e.Attributes.Ctime, e.Attributes.CtimeNs = e.Attributes.Mtime, e.Attributes.MtimeNs
			e.Attributes.Atime = 9
		}), true},
		{"a chunk dropped that nothing covers", with(func(e *filer_pb.Entry) { e.Chunks = e.Chunks[1:] }), false},
		{"a chunk not sent", with(func(e *filer_pb.Entry) { e.Chunks = append(e.Chunks, lostCreateChunk(6)) }), false},
		{"a chunk rewritten in place by another", with(func(e *filer_pb.Entry) {
			rewritten := lostCreateChunk(2)
			rewritten.Fid.FileKey = 66
			e.Chunks[1] = rewritten
		}), false},
		{"a chunk made newer by another", with(func(e *filer_pb.Entry) { e.Chunks[0].ModifiedTsNs = 50 }), false},
		{"another inode", with(func(e *filer_pb.Entry) { e.Attributes.Inode++ }), false},
		{"another creation time", with(func(e *filer_pb.Entry) { e.Attributes.Crtime++ }), false},
		{"another mode", with(func(e *filer_pb.Entry) { e.Attributes.FileMode = 0o600 }), false},
		{"a symlink", with(func(e *filer_pb.Entry) { e.Attributes.FileMode |= uint32(1 << 27) }), false},
		{"another symlink target", with(func(e *filer_pb.Entry) { e.Attributes.SymlinkTarget = "/elsewhere" }), false},
		{"another owner", with(func(e *filer_pb.Entry) { e.Attributes.Uid++ }), false},
		{"another group", with(func(e *filer_pb.Entry) { e.Attributes.Gid++ }), false},
		{"another modification time", with(func(e *filer_pb.Entry) { e.Attributes.Mtime++ }), false},
		{"another modification time within the second", with(func(e *filer_pb.Entry) { e.Attributes.MtimeNs++ }), false},
		{"another change time", with(func(e *filer_pb.Entry) { e.Attributes.Ctime = 9 }), false},
		{"another size", with(func(e *filer_pb.Entry) { e.Attributes.FileSize = 300 }), false},
		{"other inline content", with(func(e *filer_pb.Entry) { e.Content = []byte("x") }), false},
		{"another mime", with(func(e *filer_pb.Entry) { e.Attributes.Mime = "text/plain" }), false},
		{"another user xattr value", with(func(e *filer_pb.Entry) { e.Extended["xattr-user.a"] = []byte("2") }), false},
		{"a user xattr more", with(func(e *filer_pb.Entry) { e.Extended["xattr-user.b"] = []byte("1") }), false},
		{"a user xattr less", with(func(e *filer_pb.Entry) { delete(e.Extended, "xattr-user.a") }), false},
		{"an S3 tag", with(func(e *filer_pb.Entry) { e.Extended["X-Amz-Tagging-k"] = []byte("v") }), false},
		{"a hard link", with(func(e *filer_pb.Entry) { e.HardLinkId = []byte("h") }), false},
		{"a remote object", with(func(e *filer_pb.Entry) { e.RemoteEntry = &filer_pb.RemoteEntry{} }), false},
		{"a directory", with(func(e *filer_pb.Entry) { e.IsDirectory = true }), false},
		{"nothing", nil, false},
	} {
		if got := storedBySend(tc.stored, sent, sent); got != tc.want {
			t.Errorf("%s: storedBySend = %v, want %v", tc.name, got, tc.want)
		}
	}
	covering := lostCreateChunk(3)
	covering.Offset = 0
	overwritten := with(func(e *filer_pb.Entry) { e.Chunks = append(e.Chunks, covering) })
	compacted := with(func(e *filer_pb.Entry) { e.Chunks = []*filer_pb.FileChunk{e.Chunks[1], covering} })
	if !storedBySend(compacted, overwritten, overwritten) {
		t.Error("a chunk the filer dropped as covered made the create another's")
	}
	manifest := lostCreateChunk(8)
	manifest.IsChunkManifest, manifest.Offset, manifest.Size = true, 0, 200
	hiding := lostCreateChunk(9)
	hiding.Offset, hiding.Size = 0, 200
	folded := with(func(e *filer_pb.Entry) { e.Chunks = []*filer_pb.FileChunk{manifest, e.Chunks[0]} })
	unfolded := with(func(e *filer_pb.Entry) { e.Chunks = []*filer_pb.FileChunk{hiding, e.Chunks[0]} })
	if storedBySend(with(func(e *filer_pb.Entry) { e.Chunks = []*filer_pb.FileChunk{hiding} }), folded, unfolded) {
		t.Error("a chunk hidden only by a manifest's member passed for one the filer dropped")
	}
	octetStream := with(func(e *filer_pb.Entry) { e.Attributes.Mime = "application/octet-stream" })
	if !storedBySend(with(nil), octetStream, octetStream) {
		t.Error("the mime the filer stores application/octet-stream as made the create another's")
	}
	if storedBySend(octetStream, with(nil), with(nil)) {
		t.Error("a mime set since passed for the create's")
	}
	inodeless := with(func(e *filer_pb.Entry) { e.Attributes.Inode = 0 })
	if storedBySend(inodeless, inodeless, inodeless) {
		t.Error("an entry sent without an inode passed for the handle's")
	}
}

// A failed flush of an unpublished create keeps a copy of the entry it sent:
// the first and the newest few whole, the others without their chunks; one
// over a published base keeps none. (Which flush
// counts as failed, mayStore, is the end-to-end tests' to show.)
func TestFailedFlushKeepsTheEntryOfAnUnpublishedCreate(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	fh, _ := openUnpublishedCreate(t, wfs, util.FullPath("/file"), nil)
	entry := &filer_pb.Entry{Name: "file", Attributes: &filer_pb.FuseAttributes{Inode: 42}}
	fh.noteFailedFlush(nil, nil, entry)
	entry.Attributes.Inode = 43
	if sends := fh.markSince(nil).sends; len(sends) != 1 || sends[0].Attributes.Inode != 42 {
		t.Fatalf("sends %v, want a copy of the entry sent", sends)
	}
	// Each flush retries its send.
	for size := uint64(1); size <= maxFailedFolds+1; size++ {
		for range 2 {
			fh.noteFailedFlush(nil, nil, &filer_pb.Entry{Name: "file", Attributes: &filer_pb.FuseAttributes{Inode: 42, FileSize: size}})
		}
	}
	want := []uint64{0}
	for size := uint64(3); size <= maxFailedFolds+1; size++ {
		want = append(want, size)
	}
	var kept, bare []uint64
	for _, e := range fh.markSince(nil).sends {
		kept = append(kept, e.Attributes.FileSize)
	}
	if !reflect.DeepEqual(kept, want) {
		t.Fatalf("kept sends of sizes %v, want the first and the newest: %v", kept, want)
	}
	for _, s := range fh.markSince(nil).bareSends {
		bare = append(bare, s.entry.Attributes.FileSize)
	}
	if !reflect.DeepEqual(bare, []uint64{1, 2}) {
		t.Fatalf("sends kept without chunks of sizes %v, want the others: [1 2]", bare)
	}
	base := &filer_pb.Entry{Name: "file", Attributes: &filer_pb.FuseAttributes{Inode: 42}}
	fh.baseEntry.Store(base)
	fh.noteFailedFlush(nil, nil, entry)
	if sends := fh.markSince(base).sends; len(sends) != 0 {
		t.Fatalf("sends over a published base %v, want none", sends)
	}
}
