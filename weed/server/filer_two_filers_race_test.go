package weed_server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"runtime"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// Two filers on one store, each with the path locks, hard link locks and
// chunk deletion queue of its own, as two filer processes have. One client
// works on a file through the first while another works on the same file
// through the second; nothing but the store stands between the two.
//
// A round is checked against what a client loses data by: a name that is left
// reads a chunk one of the filers queued for deletion, a file is left under
// two names, or a hard link record counts fewer names than are left.
//
// On a store that refuses conflicting commits (TiKV) no round may show any of
// it. A store that takes every commit has no guard, and the same rounds there
// show that these checks do catch the races.

// racingStore is the store the two filers share. Its calls yield at random, so
// that the two filers interleave on few cores, and a write can be held back
// until the other filer is done (pausePoint).
type racingStore struct {
	filer.FilerStore
}

type pauseKey struct{}

// pausePoint, in an operation's context, holds the operation at its first
// store write to path, or its first put of key, until resume is closed.
type pausePoint struct {
	path    util.FullPath
	key     []byte
	once    sync.Once
	reached chan struct{}
	resume  chan struct{}
}

func newPausePoint(path util.FullPath, key []byte) *pausePoint {
	return &pausePoint{path: path, key: key, reached: make(chan struct{}), resume: make(chan struct{})}
}

func (pause *pausePoint) hold() {
	pause.once.Do(func() {
		close(pause.reached)
		<-pause.resume
	})
}

func yieldAtRandom() {
	switch rand.IntN(4) {
	case 0:
		runtime.Gosched()
	case 1:
		time.Sleep(time.Duration(rand.IntN(60)) * time.Microsecond)
	}
}

func (s *racingStore) beforeWrite(ctx context.Context, p util.FullPath) {
	if pause, ok := ctx.Value(pauseKey{}).(*pausePoint); ok && pause.key == nil && pause.path == p {
		pause.hold()
	}
	yieldAtRandom()
}

// ownCopy gives each filer chunks of its own, as two processes have: an
// in-memory store would hand both the same ones.
func ownCopy(entry *filer.Entry) *filer.Entry {
	copied := entry.ShallowClone()
	copied.Chunks = make([]*filer_pb.FileChunk, len(entry.Chunks))
	for i, chunk := range entry.Chunks {
		copied.Chunks[i] = proto.Clone(chunk).(*filer_pb.FileChunk)
	}
	return copied
}

func (s *racingStore) InsertEntry(ctx context.Context, entry *filer.Entry) error {
	s.beforeWrite(ctx, entry.FullPath)
	return s.FilerStore.InsertEntry(ctx, ownCopy(entry))
}

func (s *racingStore) UpdateEntry(ctx context.Context, entry *filer.Entry) error {
	s.beforeWrite(ctx, entry.FullPath)
	return s.FilerStore.UpdateEntry(ctx, ownCopy(entry))
}

func (s *racingStore) DeleteEntry(ctx context.Context, p util.FullPath) error {
	s.beforeWrite(ctx, p)
	return s.FilerStore.DeleteEntry(ctx, p)
}

func (s *racingStore) FindEntry(ctx context.Context, p util.FullPath) (*filer.Entry, error) {
	yieldAtRandom()
	entry, err := s.FilerStore.FindEntry(ctx, p)
	if err != nil {
		return nil, err
	}
	return ownCopy(entry), nil
}

func (s *racingStore) ListDirectoryEntries(ctx context.Context, dir util.FullPath, start string, includeStart bool, limit int64, each filer.ListEachEntryFunc) (string, error) {
	return s.FilerStore.ListDirectoryEntries(ctx, dir, start, includeStart, limit, func(entry *filer.Entry) (bool, error) {
		return each(ownCopy(entry))
	})
}

func (s *racingStore) ListDirectoryPrefixedEntries(ctx context.Context, dir util.FullPath, start string, includeStart bool, limit int64, prefix string, each filer.ListEachEntryFunc) (string, error) {
	return s.FilerStore.ListDirectoryPrefixedEntries(ctx, dir, start, includeStart, limit, prefix, func(entry *filer.Entry) (bool, error) {
		return each(ownCopy(entry))
	})
}

func (s *racingStore) KvGet(ctx context.Context, key []byte) ([]byte, error) {
	yieldAtRandom()
	return s.FilerStore.KvGet(ctx, key)
}

func (s *racingStore) KvPut(ctx context.Context, key []byte, value []byte) error {
	if pause, ok := ctx.Value(pauseKey{}).(*pausePoint); ok && pause.key != nil && bytes.Equal(pause.key, key) {
		pause.hold()
	}
	yieldAtRandom()
	return s.FilerStore.KvPut(ctx, key, value)
}

// The shared store declares what the store under it declares.
func (s *racingStore) IsolatesTransactions() bool {
	isolating, ok := s.FilerStore.(filer.IsolatingTransactionStore)
	return ok && isolating.IsolatesTransactions()
}

func (s *racingStore) RefusesConflictingCommits() bool {
	refusing, ok := s.FilerStore.(filer.ConflictRefusingStore)
	return ok && refusing.RefusesConflictingCommits()
}

type racingFilers struct {
	t       *testing.T
	a, b    *FilerServer
	deleted map[string]bool // the chunks either filer queued for deletion
	rounds  int
}

func newRacingFilers(t *testing.T, shared filer.FilerStore) *racingFilers {
	store := &racingStore{shared}
	server := func() *FilerServer {
		f := newRenameTestFiler(t, store)
		filer.CountLinksForTesting(f)
		return &FilerServer{filer: f, option: &FilerOption{}, entryLockTable: util.NewLockTable[util.FullPath]()}
	}
	return &racingFilers{t: t, a: server(), b: server(), deleted: map[string]bool{}}
}

// raceRound is one file, x, in a directory of its own, with the chunk c1; c2
// is the chunk a write brings. A linked file has the names x and y.
type raceRound struct {
	h      *racingFilers
	dir    string
	c1, c2 string
	linkId []byte
}

func (h *racingFilers) newRound(rc *filerRace) *raceRound {
	h.rounds++
	r := &raceRound{
		h:   h,
		dir: fmt.Sprintf("/race/%s-%d", rc.name, h.rounds),
		// spelled as the store spells them back
		c1: needle.NewFileId(3, uint64(h.rounds), 1).String(),
		c2: needle.NewFileId(4, uint64(h.rounds), 2).String(),
	}
	ctx := context.Background()
	if err := r.create(ctx, h.a, &filer_pb.CreateEntryRequest{
		Entry: &filer_pb.Entry{Name: "x", Attributes: raceFileAttributes(), Chunks: raceChunk(r.c1)},
	}); err != nil {
		h.t.Fatalf("%s: create x: %v", r.dir, err)
	}
	if rc.linked {
		if err := r.link(ctx, h.a, "x", "y"); err != nil {
			h.t.Fatalf("%s: link x to y: %v", r.dir, err)
		}
	}
	x, err := h.a.filer.FindEntry(ctx, r.path("x"))
	if err != nil || !readsChunk(x, r.c1) || rc.linked == (len(x.HardLinkId) == 0) {
		h.t.Fatalf("%s: x as set up: %v, %v", r.dir, x, err)
	}
	if rc.linked {
		r.linkId = x.HardLinkId
	}
	h.drainDeletions()
	return r
}

func raceFileAttributes() *filer_pb.FuseAttributes {
	return &filer_pb.FuseAttributes{Mtime: 1700000100, FileMode: 0644, FileSize: 4}
}

func raceChunk(fileId string) []*filer_pb.FileChunk {
	return []*filer_pb.FileChunk{{FileId: fileId, Size: 4, ModifiedTsNs: time.Now().UnixNano()}}
}

// readsChunk reports whether entry's chunks are the one chunk fileId.
func readsChunk(entry *filer.Entry, fileId string) bool {
	return entry != nil && len(entry.GetChunks()) == 1 && entry.GetChunks()[0].GetFileIdString() == fileId
}

func (r *raceRound) path(name string) util.FullPath {
	return util.NewFullPath(r.dir, name)
}

// The operations, as a mount sends them.

func (r *raceRound) lookup(fs *FilerServer, name string) (*filer_pb.Entry, error) {
	entry, err := fs.filer.FindEntry(context.Background(), r.path(name))
	if err != nil {
		return nil, err
	}
	return entry.ToProtoEntry(), nil
}

func (r *raceRound) create(ctx context.Context, fs *FilerServer, req *filer_pb.CreateEntryRequest) error {
	req.Directory = r.dir
	resp, err := fs.CreateEntry(ctx, req)
	if err != nil {
		return err
	}
	if resp.GetError() != "" {
		return errors.New(resp.GetError())
	}
	return nil
}

func (r *raceRound) update(ctx context.Context, fs *FilerServer, entry *filer_pb.Entry) error {
	_, err := fs.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{Directory: r.dir, Entry: entry})
	return err
}

type discardRenameStream struct{ grpc.ServerStream }

func (discardRenameStream) Context() context.Context                       { return context.Background() }
func (discardRenameStream) Send(*filer_pb.StreamRenameEntryResponse) error { return nil }

// rename is the mount's StreamRenameEntry. A paused rename is the unary one,
// which runs the same transaction and takes the context that carries the pause.
func (r *raceRound) rename(ctx context.Context, fs *FilerServer, from, to string) error {
	if ctx.Value(pauseKey{}) != nil {
		_, err := fs.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{
			OldDirectory: r.dir, OldName: from, NewDirectory: r.dir, NewName: to,
		})
		return err
	}
	return fs.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
		OldDirectory: r.dir, OldName: from, NewDirectory: r.dir, NewName: to,
	}, discardRenameStream{})
}

func (r *raceRound) unlink(ctx context.Context, fs *FilerServer, name string) error {
	resp, err := fs.DeleteEntry(ctx, &filer_pb.DeleteEntryRequest{Directory: r.dir, Name: name, IsDeleteData: true})
	if err != nil {
		return err
	}
	if resp.GetError() != "" {
		return errors.New(resp.GetError())
	}
	return nil
}

// link is the mount's link(2): the source gets the count with the new name in
// it, the new name is created exclusively, and the source gets its count back
// when that fails.
func (r *raceRound) link(ctx context.Context, fs *FilerServer, src, dst string) error {
	entry, err := r.lookup(fs, src)
	if err != nil {
		return err
	}
	origId, origCount := entry.HardLinkId, entry.HardLinkCounter
	if len(entry.HardLinkId) == 0 {
		entry.HardLinkId = filer.NewHardLinkId()
		entry.HardLinkCounter = 1
	}
	entry.HardLinkCounter++
	if err := r.update(ctx, fs, entry); err != nil {
		return err
	}
	if err = r.addName(ctx, fs, entry, dst); err != nil {
		entry.HardLinkId, entry.HardLinkCounter = origId, origCount
		r.update(ctx, fs, entry)
	}
	return err
}

// addName is the second half of link: it creates dst with the source as it was
// read before the first half.
func (r *raceRound) addName(ctx context.Context, fs *FilerServer, entry *filer_pb.Entry, dst string) error {
	return r.create(ctx, fs, &filer_pb.CreateEntryRequest{
		Entry: &filer_pb.Entry{
			Name: dst, Attributes: entry.Attributes, Chunks: entry.GetChunks(),
			HardLinkId: entry.HardLinkId, HardLinkCounter: entry.HardLinkCounter,
		},
		SkipCheckParentDirectory: true,
		OExcl:                    true,
	})
}

// flush is the mount's flush of a file it wrote: a create over the entry as the
// mount last read it.
func (r *raceRound) flush(ctx context.Context, fs *FilerServer, name, fileId string) error {
	stored, err := r.lookup(fs, name)
	if err != nil {
		return err
	}
	entry := proto.Clone(stored).(*filer_pb.Entry)
	entry.Chunks = raceChunk(fileId)
	return r.create(ctx, fs, &filer_pb.CreateEntryRequest{
		Entry:                    entry,
		SkipCheckParentDirectory: true,
		Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
			{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: stored},
		}},
	})
}

// overwrite is a create without a condition, as clients other than the mount
// send it (an upload over the name).
func (r *raceRound) overwrite(ctx context.Context, fs *FilerServer, name, fileId string) error {
	return r.create(ctx, fs, &filer_pb.CreateEntryRequest{
		Entry: &filer_pb.Entry{Name: name, Attributes: raceFileAttributes(), Chunks: raceChunk(fileId)},
	})
}

func (r *raceRound) rewrite(ctx context.Context, fs *FilerServer, name, fileId string) error {
	entry, err := r.lookup(fs, name)
	if err != nil {
		return err
	}
	entry.Chunks = raceChunk(fileId)
	return r.update(ctx, fs, entry)
}

func (h *racingFilers) drainDeletions() {
	for _, fs := range []*FilerServer{h.a, h.b} {
		for _, fileId := range queuedDeletions(fs.filer) {
			h.deleted[fileId] = true
		}
	}
}

// check returns what the round lost, and whether its hard link record counts
// more names than are left: that leaks the file's chunks once the last name is
// deleted and loses nothing.
func (r *raceRound) check(rc *filerRace, errA, errB error) (lost []string, overCounted bool) {
	h := r.h
	h.drainDeletions()
	ctx := context.Background()
	names := map[string]*filer.Entry{}
	linked := 0
	for _, name := range []string{"x", "y", "z", "a", "b"} {
		entry, err := h.a.filer.Store.FindEntry(ctx, r.path(name))
		if errors.Is(err, filer_pb.ErrNotFound) {
			continue
		}
		if err != nil {
			h.t.Fatalf("%s/%s: %v", r.dir, name, err)
		}
		names[name] = entry
		if len(entry.HardLinkId) > 0 {
			linked++
		}
		for _, chunk := range entry.GetChunks() {
			if h.deleted[chunk.GetFileIdString()] {
				lost = append(lost, fmt.Sprintf("%s reads chunk %s, which the filers deleted", name, chunk.GetFileIdString()))
			}
		}
	}
	if r.linkId != nil {
		value, err := h.a.filer.Store.KvGet(ctx, r.linkId)
		switch {
		case errors.Is(err, filer.ErrKvNotFound):
			if linked > 0 {
				lost = append(lost, fmt.Sprintf("%d names are left and the link record is gone", linked))
			}
		case err != nil:
			h.t.Fatalf("%s: link record: %v", r.dir, err)
		default:
			record := &filer.Entry{}
			if err := record.DecodeAttributesAndChunks(value); err != nil {
				h.t.Fatalf("%s: link record: %v", r.dir, err)
			}
			if int(record.HardLinkCounter) < linked {
				lost = append(lost, fmt.Sprintf("the link record counts %d names, %d are left", record.HardLinkCounter, linked))
			}
			overCounted = int(record.HardLinkCounter) > linked
		}
	}
	if rc.check != nil {
		lost = append(lost, rc.check(r, names, errA, errB)...)
	}
	for i := range lost {
		lost[i] = fmt.Sprintf("%s (a: %v, b: %v): %s", r.dir, errA, errB, lost[i])
	}
	return lost, overCounted
}

// filerRace is one client's operation through filer a against another's
// through filer b, on the same file.
type filerRace struct {
	name   string
	linked bool
	a, b   func(ctx context.Context, r *raceRound, fs *FilerServer) error
	// pauseAt is the name b is held at, before its first store write to it,
	// until a is done: b has read what it decides on, and a changes it.
	pauseAt string
	// atRecord holds both at their first write of the file's hard link
	// record instead, a first: each has read what it decides on, the name
	// and the record, when a goes on, and b after it.
	atRecord bool
	// caught: that schedule loses data on a store that takes every commit.
	caught bool
	check  func(r *raceRound, names map[string]*filer.Entry, errA, errB error) []string
}

func (rc *filerRace) schedule() string {
	if rc.atRecord {
		return "a, then b, held at their writes of the hard link record"
	}
	return fmt.Sprintf("b held at its write to %s while a runs", rc.pauseAt)
}

// flushedThrough checks that a's flush, if it succeeded, is what name reads.
func flushedThrough(name string) func(r *raceRound, names map[string]*filer.Entry, errA, errB error) []string {
	return func(r *raceRound, names map[string]*filer.Entry, errA, errB error) (lost []string) {
		if names[name] == nil {
			lost = append(lost, name+", which nobody unlinked, is gone")
		} else if errA == nil && !readsChunk(names[name], r.c2) {
			lost = append(lost, fmt.Sprintf("the flush of %s succeeded and %s reads %v", r.c2, name, names[name].GetChunks()))
		}
		return lost
	}
}

var twoFilerRaces = []filerRace{
	{
		name:    "rename-rename",
		a:       func(ctx context.Context, r *raceRound, fs *FilerServer) error { return r.rename(ctx, fs, "x", "y") },
		b:       func(ctx context.Context, r *raceRound, fs *FilerServer) error { return r.rename(ctx, fs, "x", "z") },
		pauseAt: "z", caught: true,
		check: func(r *raceRound, names map[string]*filer.Entry, errA, errB error) (lost []string) {
			if errA == nil && errB == nil {
				lost = append(lost, "both renames of x succeeded")
			}
			if names["y"] != nil && names["z"] != nil {
				lost = append(lost, "the file is under y and z, which share its chunks")
			}
			return lost
		},
	},
	{
		name:    "rename-unlink",
		a:       func(ctx context.Context, r *raceRound, fs *FilerServer) error { return r.rename(ctx, fs, "x", "y") },
		b:       func(ctx context.Context, r *raceRound, fs *FilerServer) error { return r.unlink(ctx, fs, "x") },
		pauseAt: "x", caught: true,
		check: func(r *raceRound, names map[string]*filer.Entry, errA, errB error) (lost []string) {
			if errA == nil && names["y"] == nil {
				lost = append(lost, "the rename succeeded and y is missing")
			}
			return lost
		},
	},
	{
		name:    "rename-overwrite",
		a:       func(ctx context.Context, r *raceRound, fs *FilerServer) error { return r.rename(ctx, fs, "x", "y") },
		b:       func(ctx context.Context, r *raceRound, fs *FilerServer) error { return r.overwrite(ctx, fs, "x", r.c2) },
		pauseAt: "x", caught: true,
	},
	{
		name:    "rename-flush",
		a:       func(ctx context.Context, r *raceRound, fs *FilerServer) error { return r.rename(ctx, fs, "x", "y") },
		b:       func(ctx context.Context, r *raceRound, fs *FilerServer) error { return r.flush(ctx, fs, "x", r.c2) },
		pauseAt: "x", caught: true,
	},
	{
		name:    "rename-update",
		a:       func(ctx context.Context, r *raceRound, fs *FilerServer) error { return r.rename(ctx, fs, "x", "y") },
		b:       func(ctx context.Context, r *raceRound, fs *FilerServer) error { return r.rewrite(ctx, fs, "x", r.c2) },
		pauseAt: "x", caught: true,
	},
	{
		// the unlink must not take a link off the file for the name the rename took along
		name: "linked-rename-unlink", linked: true,
		a:       func(ctx context.Context, r *raceRound, fs *FilerServer) error { return r.rename(ctx, fs, "x", "z") },
		b:       func(ctx context.Context, r *raceRound, fs *FilerServer) error { return r.unlink(ctx, fs, "x") },
		pauseAt: "x", caught: true,
	},
	{
		// A mount's flush of a hard-linked file goes to the name's write owner,
		// its unlink to the filer that received it: the flush writes the new
		// chunks into the record while the unlink counts the name off the
		// record as it read it, under another filer's lock.
		name: "linked-flush-unlink", linked: true,
		a:        func(ctx context.Context, r *raceRound, fs *FilerServer) error { return r.flush(ctx, fs, "x", r.c2) },
		b:        func(ctx context.Context, r *raceRound, fs *FilerServer) error { return r.unlink(ctx, fs, "x") },
		atRecord: true, caught: true,
		check: flushedThrough("y"),
	},
	{
		// the rename stores the file under its new name as it read it
		name: "linked-flush-rename", linked: true,
		a:        func(ctx context.Context, r *raceRound, fs *FilerServer) error { return r.flush(ctx, fs, "x", r.c2) },
		b:        func(ctx context.Context, r *raceRound, fs *FilerServer) error { return r.rename(ctx, fs, "y", "z") },
		atRecord: true, caught: true,
		check: flushedThrough("x"),
	},
	{
		// the flush comes between the two halves of a link
		name: "linked-flush-link", linked: true,
		a: func(ctx context.Context, r *raceRound, fs *FilerServer) error { return r.flush(ctx, fs, "x", r.c2) },
		b: func(ctx context.Context, r *raceRound, fs *FilerServer) error {
			entry, err := r.lookup(fs, "y")
			if err != nil {
				return err
			}
			entry.HardLinkCounter++
			return r.addName(ctx, fs, entry, "b")
		},
		atRecord: true, caught: true,
		check: flushedThrough("x"),
	},
	{
		name: "link-link", linked: true,
		a:       func(ctx context.Context, r *raceRound, fs *FilerServer) error { return r.link(ctx, fs, "x", "b") },
		b:       func(ctx context.Context, r *raceRound, fs *FilerServer) error { return r.link(ctx, fs, "y", "b") },
		pauseAt: "b",
		check: func(r *raceRound, names map[string]*filer.Entry, errA, errB error) (lost []string) {
			if errA == nil && errB == nil {
				lost = append(lost, "both links to b succeeded")
			}
			return lost
		},
	},
	{
		name: "link-unlink", linked: true,
		a:       func(ctx context.Context, r *raceRound, fs *FilerServer) error { return r.link(ctx, fs, "x", "a") },
		b:       func(ctx context.Context, r *raceRound, fs *FilerServer) error { return r.unlink(ctx, fs, "x") },
		pauseAt: "x",
	},
	{
		name: "unlink-unlink", linked: true,
		a:       func(ctx context.Context, r *raceRound, fs *FilerServer) error { return r.unlink(ctx, fs, "x") },
		b:       func(ctx context.Context, r *raceRound, fs *FilerServer) error { return r.unlink(ctx, fs, "y") },
		pauseAt: "y",
	},
	{
		name: "write-unlink", linked: true,
		a:       func(ctx context.Context, r *raceRound, fs *FilerServer) error { return r.flush(ctx, fs, "x", r.c2) },
		b:       func(ctx context.Context, r *raceRound, fs *FilerServer) error { return r.unlink(ctx, fs, "y") },
		pauseAt: "y",
		check: func(r *raceRound, names map[string]*filer.Entry, errA, errB error) (lost []string) {
			if names["x"] == nil {
				lost = append(lost, "x, which nobody unlinked, is gone")
			}
			return lost
		},
	},
}

type raceOutcome struct {
	rounds, okA, okB, overCounted int
	lost                          []string
}

func (o *raceOutcome) add(r *raceRound, rc *filerRace, errA, errB error) {
	o.rounds++
	if errA == nil {
		o.okA++
	}
	if errB == nil {
		o.okB++
	}
	lost, overCounted := r.check(rc, errA, errB)
	o.lost = append(o.lost, lost...)
	if overCounted {
		o.overCounted++
	}
}

func (o *raceOutcome) String() string {
	return fmt.Sprintf("%d rounds, a succeeded in %d, b in %d, lost data in %d, link record counts too many names in %d",
		o.rounds, o.okA, o.okB, len(o.lost), o.overCounted)
}

// paused runs one round with b held at its write to rc.pauseAt while a runs,
// or with both held at the record (atRecord).
func (h *racingFilers) paused(rc *filerRace) *raceOutcome {
	r := h.newRound(rc)
	var errA, errB error
	if rc.atRecord {
		errA, errB = h.heldAtRecord(rc, r)
	} else {
		pause := newPausePoint(r.path(rc.pauseAt), nil)
		done := make(chan struct{})
		go func() {
			defer close(done)
			errB = rc.b(context.WithValue(context.Background(), pauseKey{}, pause), r, h.b)
		}()
		select {
		case <-pause.reached:
			errA = rc.a(context.Background(), r, h.a)
			close(pause.resume)
		case <-done:
			h.t.Fatalf("%s: b ended without a write to %s: %v", r.dir, rc.pauseAt, errB)
		}
		<-done
	}
	outcome := &raceOutcome{}
	outcome.add(r, rc, errA, errB)
	return outcome
}

// heldAtRecord holds a at its first write of the round's hard link record,
// runs b up to its own, lets a end and then b. b may end before it writes the
// record, where the store let it see what a has not committed yet, or nothing
// of a's file.
func (h *racingFilers) heldAtRecord(rc *filerRace, r *raceRound) (errA, errB error) {
	pauseA, pauseB := newPausePoint("", r.linkId), newPausePoint("", r.linkId)
	doneA, doneB := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(doneA)
		errA = rc.a(context.WithValue(context.Background(), pauseKey{}, pauseA), r, h.a)
	}()
	select {
	case <-pauseA.reached:
	case <-doneA:
		h.t.Fatalf("%s: a ended without a write to the hard link record: %v", r.dir, errA)
	}
	go func() {
		defer close(doneB)
		errB = rc.b(context.WithValue(context.Background(), pauseKey{}, pauseB), r, h.b)
	}()
	select {
	case <-pauseB.reached:
	case <-doneB:
	}
	close(pauseA.resume)
	<-doneA
	close(pauseB.resume)
	<-doneB
	return errA, errB
}

// raced runs rounds with a and b started together.
func (h *racingFilers) raced(rc *filerRace, rounds int) *raceOutcome {
	outcome := &raceOutcome{}
	for i := 0; i < rounds; i++ {
		r := h.newRound(rc)
		start := make(chan struct{})
		var errA, errB error
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			yieldAtRandom()
			errA = rc.a(context.Background(), r, h.a)
		}()
		go func() {
			defer wg.Done()
			<-start
			yieldAtRandom()
			errB = rc.b(context.Background(), r, h.b)
		}()
		close(start)
		wg.Wait()
		outcome.add(r, rc, errA, errB)
	}
	return outcome
}

const twoFilerRaceRounds = 100

// runTwoFilerRaces runs every race on a store of its own. refuses says that
// the store refuses conflicting commits: no round may lose data. On a store
// that does not, the schedules marked caught must.
func runTwoFilerRaces(t *testing.T, newStore func(t *testing.T) filer.FilerStore, refuses bool) {
	swapNotificationQueue(t, &captureQueue{})
	for i := range twoFilerRaces {
		rc := &twoFilerRaces[i]
		t.Run(rc.name, func(t *testing.T) {
			t.Parallel()
			h := newRacingFilers(t, newStore(t))
			paused := h.paused(rc)
			raced := h.raced(rc, twoFilerRaceRounds)
			t.Logf("%s: %v", rc.schedule(), paused)
			t.Logf("started together: %v", raced)
			lost := append(paused.lost, raced.lost...)
			if refuses {
				for n, l := range lost {
					if n == 5 {
						t.Errorf("... and %d more", len(lost)-n)
						break
					}
					t.Error(l)
				}
				return
			}
			for n, l := range lost {
				if n == 3 {
					break
				}
				t.Logf("as expected without a guard: %s", l)
			}
			if rc.caught && len(paused.lost) == 0 {
				t.Errorf("the checks did not catch %s on a store that takes every commit", rc.name)
			}
		})
	}
}

// On a store that refuses conflicting commits the delete of a file reads it
// again in the transaction that deletes it. What another filer made of the
// file since the delete first read it is what the delete goes by: its lock
// mark and its modification time, and its chunks are the ones deleted; a file
// renamed away is not found, and the chunks its new name reads stay.
func TestDeleteGoesByTheFileItsTransactionReads(t *testing.T) {
	const moved = "/ckpt/run/moved"
	put := func(change func(*filer.Entry)) func(*testing.T, *FilerServer, *versionedTxnStore) {
		return func(t *testing.T, _ *FilerServer, store *versionedTxnStore) {
			entry := layoutEntry("2", otherChunk)
			change(entry)
			if err := store.InsertEntry(context.Background(), entry); err != nil {
				t.Errorf("b's write: %v", err)
			}
		}
	}
	marked := put(func(entry *filer.Entry) { entry.Extended[filer_pb.ExtLockRequiredKey] = []byte("lock-1") })
	modified := put(func(entry *filer.Entry) { entry.Mtime = time.Unix(1700000100, 0) })
	replaced := put(func(*filer.Entry) {})
	renamed := func(t *testing.T, b *FilerServer, _ *versionedTxnStore) {
		if _, err := b.AtomicRenameEntry(context.Background(), &filer_pb.AtomicRenameEntryRequest{
			OldDirectory: "/ckpt/run", OldName: "layout", NewDirectory: "/ckpt/run", NewName: "moved",
		}); err != nil {
			t.Errorf("b's rename: %v", err)
		}
	}
	for _, tc := range []struct {
		name      string
		nth       int32 // the lookup of the file by a after which b writes
		write     func(*testing.T, *FilerServer, *versionedTxnStore)
		refused   bool
		stays     string   // what is stored afterwards, if anything
		deleted   []string // the chunks a deletes
		conflicts int32    // commits of a's the store refused
	}{
		{"marked for a lock after the delete read it", 1, marked, true, layoutPath, nil, 0},
		{"marked for a lock after the transaction read it", 2, marked, true, layoutPath, nil, 1},
		{"modified past the cutoff after the delete read it", 1, modified, false, layoutPath, nil, 0},
		{"modified past the cutoff after the transaction read it", 2, modified, false, layoutPath, nil, 1},
		{"replaced after the delete read it", 1, replaced, false, "", []string{otherChunk}, 0},
		{"replaced after the transaction read it", 2, replaced, false, "", []string{otherChunk}, 1},
		{"renamed after the delete read it", 1, renamed, false, moved, nil, 0},
		{"renamed after the transaction read it", 2, renamed, false, moved, nil, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b, store, _ := twoFilersOnOneStore(t)
			store.entries[layoutPath] = layoutEntry("1", storedChunk)
			meanwhile(store, layoutPath, tc.nth, func() { tc.write(t, b, store) })

			resp, err := a.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{
				Directory: "/ckpt/run", Name: "layout", IsDeleteData: true,
				IfNotModifiedAfterNs: time.Unix(1700000050, 0).UnixNano(),
			})

			if tc.refused {
				checkRefused(t, "a's delete", resp, err)
			} else {
				checkAnswered(t, "a's delete", resp, err)
			}
			for _, p := range []string{layoutPath, moved} {
				if p == tc.stays {
					storedEntry(t, store, p)
				} else {
					checkNotStored(t, store, p)
				}
			}
			checkDeletions(t, a.filer, tc.deleted...)
			if conflicts := store.conflicts.Load(); conflicts != tc.conflicts {
				t.Fatalf("%d commits refused, want %d", conflicts, tc.conflicts)
			}
		})
	}
}

// A store that takes every commit, shared by two filers, has nothing that
// serializes their operations on one path: the races corrupt it, and the
// checks say so. This pins that the checks of the TiKV test (under the tikv
// build tag) are able to fail.
func TestTwoFilersOnAStoreThatTakesEveryCommitLoseData(t *testing.T) {
	runTwoFilerRaces(t, func(t *testing.T) filer.FilerStore {
		store := newRenameTestStore()
		store.kv = map[string][]byte{}
		return store
	}, false)
}

// renamedMeanwhileStore has another filer rename x to y between the read and the write
// of an update of x. As on Redis, the write can tell that x is gone.
type renamedMeanwhileStore struct {
	filer.FilerStore
	rename func()
}

func (s *renamedMeanwhileStore) UpdateEntry(ctx context.Context, entry *filer.Entry) error {
	if rename := s.rename; rename != nil {
		s.rename = nil
		rename()
	}
	if _, err := s.FindEntry(ctx, entry.FullPath); err != nil && filer.IsUpdateOnly(ctx) {
		return err
	}
	return s.FilerStore.UpdateEntry(ctx, entry)
}

// A mount that exports its files has the filer index a file once it is looked
// up, and the program that looked it up can rename it at the same moment.
func TestUpdateOfAFileThatAnotherFilerRenamesLeavesOneName(t *testing.T) {
	for _, op := range []string{"update", "index"} {
		t.Run(op, func(t *testing.T) {
			store := &renamedMeanwhileStore{FilerStore: newMapStore(t)}
			h := newRacingFilers(t, store)
			r := h.newRound(&filerRace{name: op})
			ctx := context.Background()
			x, err := h.a.filer.FindEntry(ctx, r.path("x"))
			if err != nil {
				t.Fatal(err)
			}
			store.rename = func() {
				if err := r.rename(ctx, h.b, "x", "y"); err != nil {
					t.Errorf("rename: %v", err)
				}
			}
			if op == "update" {
				entry := x.ToProtoEntry()
				entry.Attributes.FileMode = 0600
				if err := r.update(ctx, h.a, entry); status.Code(err) != codes.NotFound {
					t.Errorf("update: %v, want NotFound", err)
				}
			} else if _, err := h.a.IndexInodes(ctx, &filer_pb.IndexInodesRequest{Items: []*filer_pb.IndexInodesRequest_Item{
				{Directory: r.dir, Name: "x", Inode: x.ShownInode()},
			}}); err != nil {
				t.Errorf("index: %v", err)
			}
			if store.rename != nil {
				t.Fatal("x was not updated")
			}
			if entry, err := r.lookup(h.a, "x"); err != filer_pb.ErrNotFound {
				t.Errorf("x is back: %v, %v", entry, err)
			}
			if _, err := r.lookup(h.a, "y"); err != nil {
				t.Errorf("y: %v", err)
			}
		})
	}
}

// renamedBeforeReadStore has another filer rename x once its update has begun,
// before the store wrapper reads x again or stores its inode row.
type renamedBeforeReadStore struct {
	renamedMeanwhileStore
	afterRead bool // rename it right after that read
}

func (s *renamedBeforeReadStore) renameFirst(ctx context.Context) {
	if rename := s.rename; rename != nil && filer.IsUpdateOnly(ctx) {
		s.rename = nil
		rename()
	}
}

func (s *renamedBeforeReadStore) FindEntry(ctx context.Context, p util.FullPath) (*filer.Entry, error) {
	if !s.afterRead {
		s.renameFirst(ctx)
	}
	entry, err := s.FilerStore.FindEntry(ctx, p)
	s.renameFirst(ctx)
	return entry, err
}

func (s *renamedBeforeReadStore) KvPut(ctx context.Context, key, value []byte) error {
	s.renameFirst(ctx)
	return s.FilerStore.KvPut(ctx, key, value)
}

func TestUpdateOfAnIndexedFileThatAnotherFilerRenamesKeepsItsInode(t *testing.T) {
	for i := range 4 {
		isDirectory, afterRead := i&1 != 0, i&2 != 0
		t.Run(fmt.Sprintf("directory=%v,afterRead=%v", isDirectory, afterRead), func(t *testing.T) {
			store := &renamedBeforeReadStore{renamedMeanwhileStore{FilerStore: newMapStore(t)}, afterRead}
			h := newRacingFilers(t, store)
			r := h.newRound(&filerRace{name: "indexed"})
			ctx := context.Background()
			attributes := raceFileAttributes()
			attributes.Inode, attributes.Indexed = 77, true
			if isDirectory {
				attributes.FileMode = uint32(os.ModeDir | 0755)
			}
			if err := r.create(ctx, h.a, &filer_pb.CreateEntryRequest{Entry: &filer_pb.Entry{Name: "from", IsDirectory: isDirectory, Attributes: attributes}}); err != nil {
				t.Fatal(err)
			}
			entry, err := r.lookup(h.a, "from")
			if err != nil {
				t.Fatal(err)
			}
			store.rename = func() {
				if err := r.rename(ctx, h.b, "from", "to"); err != nil {
					t.Errorf("rename: %v", err)
				}
			}
			entry.Attributes.Uid = 5
			if err := r.update(ctx, h.a, entry); status.Code(err) != codes.NotFound {
				t.Errorf("update: %v, want NotFound", err)
			}
			if store.rename != nil {
				t.Fatal("the update did not read the entry")
			}
			if found, err := h.a.filer.FindEntryByInode(ctx, 77, util.FullPath(r.dir)); err != nil || found.FullPath != r.path("to") {
				t.Errorf("inode 77 leads to %v, %v", found, err)
			}
		})
	}
}

// The filer shows a root that no store has until it is first updated.
func TestUpdateOfTheRootStoresIt(t *testing.T) {
	h := newRacingFilers(t, &renamedMeanwhileStore{FilerStore: newMapStore(t)})
	ctx := context.Background()
	root := filer.Root.ToProtoEntry()
	root.Attributes.Uid = 5
	if _, err := h.a.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{Directory: "/", Entry: root}); err != nil {
		t.Fatal(err)
	}
	if stored, err := h.a.filer.Store.FindEntry(ctx, "/"); err != nil || stored.Uid != 5 {
		t.Errorf("stored root: %v, %v", stored, err)
	}
}
