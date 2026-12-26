package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// Object naming (Block 1.2): on a named volume every object a session writes
// carries the session's g, created once by the exclusive create; a commit
// names, at each position, an object of its own session or exactly the base
// root's reference. These tests run on a named volume.

var namedHolder = layout.HolderID{Epoch: 1, Holder: "a", ClaimID: "k-a"}

func namedVolume(t *testing.T) (context.Context, *fakeFiler, *BCatalog, VolumeRef, *LayoutRemote) {
	t.Helper()
	ff := newFakeFiler()
	return namedVolumeOn(t, ff, ff)
}

// namedVolumeOn is namedVolume over f (ff, or a wrapper of it). The remote is
// bound on the accepted start record, as production binds at attach.
func namedVolumeOn(t *testing.T, ff *fakeFiler, f Filer) (context.Context, *fakeFiler, *BCatalog, VolumeRef, *LayoutRemote) {
	t.Helper()
	ctx := context.Background()
	cat, err := NewBCatalog(f, newFakeBlobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	geo := layout.Geometry{SizeBytes: 2 * layout.ShardSize * 4096, BlockSize: 4096, ChunkBytes: 4096}
	v := createNamed(t, ctx, cat, "v", geo)
	s, err := cat.Store(v)
	if err != nil {
		t.Fatal(err)
	}
	h := claimNamedAt(t, ctx, s, geo)
	r, err := NewLayoutRemote(cat, v, namedHolder)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.BindHead(h))
	return ctx, ff, cat, v, r
}

// isRecordPath reports whether p is a volume's record: HEAD of an unnamed
// volume's directory, or an entry of names/.
func isRecordPath(p string) bool {
	return path.Base(p) == layout.HeadName || path.Base(path.Dir(p)) == layout.NamedRecordDir
}

// isRecordEntry is isRecordPath for a (directory, entry name) pair, as a
// Filer method receives them.
func isRecordEntry(dir, name string) bool { return isRecordPath(path.Join(dir, name)) }

// recordDirOf and recordNameOf are where v's record is, under /blocks.
func recordDirOf(v VolumeRef) string {
	if v.IsNamed() {
		return "/blocks/" + layout.NamedRecordDir
	}
	return "/blocks/" + v.Dir()
}

func recordNameOf(v VolumeRef) string {
	if v.IsNamed() {
		return v.Name
	}
	return layout.HeadName
}

// readerOf is a reader of v's objects under /blocks.
func readerOf(v VolumeRef, s *LayoutStore) (*layout.Reader, error) {
	if v.IsNamed() {
		return layout.NewNamedReader("/blocks/"+layout.NamedObjectsDir, v.ID, s.Fetch)
	}
	return layout.NewReader("/blocks", v.Dir(), s.Fetch)
}

// createNamed creates the named volume name by the one create and
// returns its ref.
func createNamed(t *testing.T, ctx context.Context, cat *BCatalog, name string, geo layout.Geometry) VolumeRef {
	t.Helper()
	res, err := cat.CreateNamed(ctx, name, geo)
	if err != nil || res.Outcome != NamedCreated {
		t.Fatalf("create %s: %+v %v", name, res, err)
	}
	return res.Ref
}

// replyHoldFiler applies the first HEAD update after arm, then holds its
// reply until release (the write landed; the writer does not know yet).
type replyHoldFiler struct {
	Filer
	mu      sync.Mutex
	armed   bool
	entered chan struct{}
	release chan struct{}
}

func (f *replyHoldFiler) arm() { f.mu.Lock(); f.armed = true; f.mu.Unlock() }

func (f *replyHoldFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	err := f.Filer.UpdateEntry(ctx, dir, e, expected)
	if isRecordPath(path.Join(dir, e.Name)) {
		f.mu.Lock()
		hold := f.armed
		f.armed = false
		f.mu.Unlock()
		if hold {
			close(f.entered)
			<-f.release
		}
	}
	return err
}

// namedPut opens the session (the key needs its g) and stores data at i.
func namedPut(t *testing.T, ctx context.Context, r *LayoutRemote, i uint64, data string) storage.ChunkRef {
	t.Helper()
	if _, err := r.Begin(ctx); err != nil {
		t.Fatal(err)
	}
	b := []byte(data)
	key := r.ChunkKey(i, layout.Sum(b))
	if err := r.Put(ctx, key, b); err != nil {
		t.Fatal(err)
	}
	return storage.ChunkRef{Key: key, SHA256: layout.Sum(b), Encoding: "full"}
}

// namedCommit commits changes by change against the engine's current view.
func namedCommit(ctx context.Context, r *LayoutRemote, lsn uint64, changes map[uint64]*storage.ChunkRef) error {
	h, err := r.GetHead(ctx)
	if err != nil {
		return err
	}
	exp := storage.ChunkHeadVersion{Gen: h.Gen, Epoch: 1}
	next := storage.ChunkHead{Epoch: 1, RemoteLSN: lsn}
	if err := r.CheckCommitDelta(ctx, exp, next, changes); err != nil {
		return err
	}
	_, err = r.CASHeadDelta(ctx, exp, next, changes)
	return err
}

func objectOf(t *testing.T, ref storage.ChunkRef) layout.ChunkName {
	t.Helper()
	lr, err := ParseLayoutKey(ref.Key)
	if err != nil {
		t.Fatal(err)
	}
	return lr.Chunk
}

// recordWrites counts HEAD writes and object creates from now on.
type recordWrites struct {
	mu            sync.Mutex
	head, creates int
}

func (w *recordWrites) install(ff *fakeFiler) {
	ff.failUpdate = func(p string) error {
		if isRecordPath(p) {
			w.mu.Lock()
			w.head++
			w.mu.Unlock()
		}
		return nil
	}
	ff.beforeCreate = func(p string) {
		w.mu.Lock()
		w.creates++
		w.mu.Unlock()
	}
}

func (w *recordWrites) counts() (int, int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.head, w.creates
}

// A commit naming, at some position, neither an object of its own
// session nor the base root's reference there is refused by its check,
// whether the reference is made up or names a real object an aborted session
// wrote; HEAD does not move.
func TestNamedCommitRefusesAWrongReference(t *testing.T) {
	cases := map[string]func(t *testing.T, ctx context.Context, r *LayoutRemote, v VolumeRef) (uint64, storage.ChunkRef){
		"made up": func(t *testing.T, ctx context.Context, r *LayoutRemote, v VolumeRef) (uint64, storage.ChunkRef) {
			b := []byte("never written")
			key := LayoutKey(layout.Ref{Owner: v.Name, OwnerID: v.ID, Chunk: layout.ChunkName{Index: 9, Hash: layout.Sum(b), SessionGen: 12345}})
			return 9, storage.ChunkRef{Key: key, SHA256: layout.Sum(b), Encoding: "full"}
		},
		"an aborted session's object": func(t *testing.T, ctx context.Context, r *LayoutRemote, v VolumeRef) (uint64, storage.ChunkRef) {
			ref := namedPut(t, ctx, r, 9, "aborted")
			if got, err := r.AbortOpenSession(ctx); err != nil || got != SessionAborted {
				t.Fatalf("abort: %q %v", got, err)
			}
			return 9, ref
		},
	}
	for name, wrong := range cases {
		t.Run(name, func(t *testing.T) {
			ctx, _, _, v, r := namedVolume(t)
			first := namedPut(t, ctx, r, 7, "first")
			if err := namedCommit(ctx, r, 1, map[uint64]*storage.ChunkRef{7: &first}); err != nil {
				t.Fatal(err)
			}
			i, bad := wrong(t, ctx, r, v)
			own := namedPut(t, ctx, r, 7, "second")
			before, err := r.GetHead(ctx)
			if err != nil {
				t.Fatal(err)
			}
			err = namedCommit(ctx, r, 2, map[uint64]*storage.ChunkRef{7: &own, i: &bad})
			if !errors.Is(err, layout.ErrWrongReference) {
				t.Fatalf("commit naming %s at %d: %v; want ErrWrongReference", bad.Key, i, err)
			}
			after, err := r.GetHead(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if after.RemoteLSN != before.RemoteLSN || len(after.Chunks) != len(before.Chunks) {
				t.Fatalf("HEAD moved: %+v -> %+v", before, after)
			}
		})
	}
}

// After its session was aborted (the abort accepted first, through the
// binding's serialised point), a commit of what that session uploaded is
// refused by the process itself from its own last accepted record: it opens
// no new session to adopt the upload, and sends no record write and no object.
func TestNamedCommitAfterAbortRefusedByTheProcess(t *testing.T) {
	ctx, ff, _, _, r := namedVolume(t)
	ref := namedPut(t, ctx, r, 7, "staged")
	if got, err := r.AbortOpenSession(ctx); err != nil || got != SessionAborted {
		t.Fatalf("abort: %q %v", got, err)
	}
	h, err := r.GetHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	w := &recordWrites{}
	w.install(ff)
	exp := storage.ChunkHeadVersion{Gen: h.Gen, Epoch: 1}
	next := storage.ChunkHead{Epoch: 1, RemoteLSN: 1}
	changes := map[uint64]*storage.ChunkRef{7: &ref}
	err = r.CheckCommitDelta(ctx, exp, next, changes)
	if err == nil {
		_, err = r.CASHeadDelta(ctx, exp, next, changes)
	}
	heads, creates := w.counts()
	if !errors.Is(err, layout.ErrWrongReference) || heads != 0 || creates != 0 {
		t.Fatalf("commit after abort: %v, %d HEAD writes, %d creates; want ErrWrongReference and nothing sent", err, heads, creates)
	}
}

// Change one chunk of many, abort a cut, cut again, clean,
// read back. The aborted sessions' objects are gone, every referenced object
// stays and every byte reads back. The same content at the same index is
// written by sessions whose g gains a digit (g9 -> g11 sorts as "-g11" <
// "-g9"), cleaned with a page of one name, so the cursor resumes between them.
func TestNamedAbortedCutsCleanedEveryByteReadsBack(t *testing.T) {
	prev := cleanPage
	cleanPage = 1
	t.Cleanup(func() { cleanPage = prev })
	ctx, ff, cat, v, r := namedVolume(t)
	want := map[uint64]storage.ChunkRef{}
	data := map[uint64]string{}
	changes := map[uint64]*storage.ChunkRef{}
	for i := uint64(0); i < 8; i++ {
		data[i] = fmt.Sprintf("base-%d", i)
		ref := namedPut(t, ctx, r, i, data[i])
		want[i], changes[i] = ref, &ref
	}
	if err := namedCommit(ctx, r, 1, changes); err != nil {
		t.Fatal(err)
	}
	var aborted []layout.ChunkName
	for crossed := false; !crossed; {
		if len(aborted) == 12 {
			t.Fatalf("12 aborted sessions and no session g crossed 9 -> 10 (names %v): the names carry no session", aborted)
		}
		ref := namedPut(t, ctx, r, 3, "dup")
		n := objectOf(t, ref)
		aborted = append(aborted, n)
		crossed = n.SessionGen >= 10 && len(aborted) > 1 && aborted[0].SessionGen < 10
		if got, err := r.AbortOpenSession(ctx); err != nil || got != SessionAborted {
			t.Fatalf("abort: %q %v", got, err)
		}
	}
	ref := namedPut(t, ctx, r, 3, "dup")
	data[3], want[3] = "dup", ref
	if err := namedCommit(ctx, r, 2, map[uint64]*storage.ChunkRef{3: &ref}); err != nil {
		t.Fatal(err)
	}
	pool := path.Join("/blocks", v.Dir(), layout.PoolDir)
	if err := ff.CreateEntry(ctx, pool, &filerpb.Entry{Name: "0", IsDirectory: true}, false); err != nil && !errors.Is(err, ErrExists) {
		t.Fatal(err)
	}
	// A named volume is cleaned by CleanNamed (the old batch refuses it).
	if _, err := cat.CleanNamed(ctx, v); err != nil {
		t.Fatal(err)
	}
	s, err := cat.Store(v)
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range aborted {
		if n == objectOf(t, ref) {
			t.Fatalf("an aborted session's object %s is the committed one: no session name", n)
		}
		if present(t, s, n) {
			t.Fatalf("an aborted session's object %s survived the cleaning", n)
		}
	}
	for i, ref := range want {
		if !present(t, s, objectOf(t, ref)) {
			t.Fatalf("referenced object %s was removed", objectOf(t, ref))
		}
		got, err := r.Get(ctx, ref.Key)
		if err != nil || string(got) != data[i] {
			t.Fatalf("read back %d: %q %v; want %q", i, got, err, data[i])
		}
	}
}

// No upload before the begin is known accepted. The begin LANDS and its
// reply is held; an upload worker of the same cut (begin, key, put, as the
// cut runs it) sends no create meanwhile. Released, the upload goes under the
// name of the session that begin opened. A key made with no session open
// names none and its upload is refused, no create sent.
func TestNamedNoCreateUntilTheBeginIsKnownAccepted(t *testing.T) {
	t.Run("applied begin, reply held", func(t *testing.T) {
		ff := newFakeFiler()
		rh := &replyHoldFiler{Filer: ff, entered: make(chan struct{}), release: make(chan struct{})}
		ctx, _, cat, v, r := namedVolumeOn(t, ff, rh)
		w := &recordWrites{}
		w.install(ff)
		rh.arm()
		begun := make(chan error, 1)
		go func() { _, err := r.Begin(ctx); begun <- err }()
		<-rh.entered
		b := []byte("raced")
		key := make(chan string, 1)
		uploaded := make(chan error, 1)
		go func() {
			if _, err := r.Begin(ctx); err != nil {
				uploaded <- err
				return
			}
			k := r.ChunkKey(7, layout.Sum(b))
			key <- k
			uploaded <- r.Put(ctx, k, b)
		}()
		select {
		case err := <-uploaded:
			t.Fatalf("the upload ended while the begin's reply was held: %v", err)
		case <-time.After(300 * time.Millisecond):
		}
		if _, creates := w.counts(); creates != 0 {
			t.Fatalf("%d creates while the begin's reply was held; want none", creates)
		}
		close(rh.release)
		if err := <-begun; err != nil {
			t.Fatal(err)
		}
		if err := <-uploaded; err != nil {
			t.Fatal(err)
		}
		h, _, err := cat.ReadHead(ctx, v)
		if err != nil {
			t.Fatal(err)
		}
		n := objectOf(t, storage.ChunkRef{Key: <-key})
		if h.Activity.Kind != layout.ActSnap || h.Activity.Session != activityName("s-", n.SessionGen) {
			t.Fatalf("upload named session g%d; the begin opened %+v", n.SessionGen, h.Activity)
		}
		s, _ := cat.Store(v)
		if !present(t, s, n) {
			t.Fatalf("object %s absent after the upload", n)
		}
	})
	t.Run("no session", func(t *testing.T) {
		ctx, ff, _, _, r := namedVolume(t)
		w := &recordWrites{}
		w.install(ff)
		b := []byte("early")
		err := r.Put(ctx, r.ChunkKey(7, layout.Sum(b)), b)
		_, creates := w.counts()
		if !errors.Is(err, storage.ErrChunkKeyInvalid) || creates != 0 {
			t.Fatalf("upload under a key made with no session: %v, %d creates; want ErrChunkKeyInvalid, none", err, creates)
		}
	})
}

// An object is created once. A second exclusive create of an existing
// name leaves its entry as it was (same writer, same stored ids); an upload
// in another session under an earlier session's key is refused and changes
// nothing.
func TestNamedSecondCreateLeavesTheEntry(t *testing.T) {
	t.Run("store", func(t *testing.T) {
		ctx, ff, cat, v, _ := namedVolume(t)
		s, err := cat.Store(v)
		if err != nil {
			t.Fatal(err)
		}
		n := layout.ChunkName{Index: 1, Hash: layout.Sum([]byte("x")), SessionGen: 5}
		if err := s.Create(ctx, n.Path(), []byte("x"), "s-5"); err != nil {
			t.Fatal(err)
		}
		before := entryState(t, ff, path.Join("/blocks", v.Dir(), n.Path()))
		if err := s.Create(ctx, n.Path(), []byte("x"), "s-7"); !errors.Is(err, layout.ErrExists) {
			t.Fatalf("second create: %v; want ErrExists", err)
		}
		if after := entryState(t, ff, path.Join("/blocks", v.Dir(), n.Path())); after != before {
			t.Fatalf("entry changed by a refused create: %s -> %s", before, after)
		}
	})
	t.Run("remote", func(t *testing.T) {
		ctx, ff, _, v, r := namedVolume(t)
		ref := namedPut(t, ctx, r, 7, "x")
		if got, err := r.AbortOpenSession(ctx); err != nil || got != SessionAborted {
			t.Fatalf("abort: %q %v", got, err)
		}
		p := path.Join("/blocks", v.Dir(), objectOf(t, ref).Path())
		before := entryState(t, ff, p)
		if _, err := r.Begin(ctx); err != nil {
			t.Fatal(err)
		}
		err := r.Put(ctx, ref.Key, []byte("x"))
		if after := entryState(t, ff, p); err == nil || after != before {
			t.Fatalf("upload under an earlier session's key: %v, entry %s -> %s; want refused, unchanged", err, before, after)
		}
	})
}

func entryState(t *testing.T, ff *fakeFiler, p string) string {
	t.Helper()
	ff.mu.Lock()
	defer ff.mu.Unlock()
	e := ff.entries[p]
	if e == nil {
		t.Fatalf("no entry %s", p)
	}
	var fids []string
	for _, c := range e.Chunks {
		fids = append(fids, c.FileId)
	}
	return fmt.Sprintf("session=%s mark=%s fids=%s", e.Extended[layoutSession], e.Extended[layoutMark], strings.Join(fids, ","))
}

// Every site that does not read the named form refuses a named volume
// with a typed error before any write: fork and restore from a snapshot,
// volume delete, snapshot delete and its intent, verify, the orphan tool, and
// the usage the offline commands decode references for.
func TestNamedVolumeRefusedWhereNotRead(t *testing.T) {
	ctx, ff, cat, v, _ := namedVolume(t)
	target := newRef(t, "t")
	sites := map[string]func() error{
		"fork/restore from a snapshot": func() error { _, err := cat.Restore(ctx, v, "s1", target); return err },
		"volume delete":                func() error { _, err := cat.DeleteVolume(ctx, v, okDeleteAuthority{}); return err },
		"snapshot delete":              func() error { _, err := cat.DeleteSnapshot(ctx, v, "s1"); return err },
		"snapshot delete intent": func() error {
			_, err := cat.RunSnapshotDeleteOperation(ctx, v, SnapshotOperation{VolumeID: v.ID, Verb: "delete"}, nil)
			return err
		},
		"verify": func() error {
			_, err := VerifyLayout(ctx, filerBlobs{ff, newFakeBlobs()}, "/blocks", v.Dir(), layout.VerifyOptions{})
			return err
		},
		"orphan tool": func() error {
			_, err := VerifyLayout(ctx, filerBlobs{ff, newFakeBlobs()}, "/blocks", v.Dir(), layout.VerifyOptions{Orphans: true})
			return err
		},
		"usage (offline commands)": func() error { _, err := cat.Usage(ctx, v); return err },
	}
	for name, run := range sites {
		t.Run(name, func(t *testing.T) {
			ff.mu.Lock()
			updates, deletes, written := ff.updates, ff.deletes, len(ff.written)
			ff.mu.Unlock()
			err := run()
			ff.mu.Lock()
			wrote := ff.updates != updates || ff.deletes != deletes || len(ff.written) != written
			ff.mu.Unlock()
			if !errors.Is(err, ErrNamedVolume) || wrote {
				t.Fatalf("%s on a named volume: %v, wrote %t; want ErrNamedVolume, no write", name, err, wrote)
			}
		})
	}
}

// The session guard alone: an earlier session's key whose object was
// never written is refused in a later session with no create sent, so no
// object is ever created under an ended session's name.
func TestNamedEndedSessionKeyNeverCreated(t *testing.T) {
	ctx, ff, cat, v, r := namedVolume(t)
	if _, err := r.Begin(ctx); err != nil {
		t.Fatal(err)
	}
	b := []byte("never sent")
	key := r.ChunkKey(7, layout.Sum(b))
	if got, err := r.AbortOpenSession(ctx); err != nil || got != SessionAborted {
		t.Fatalf("abort: %q %v", got, err)
	}
	if _, err := r.Begin(ctx); err != nil {
		t.Fatal(err)
	}
	w := &recordWrites{}
	w.install(ff)
	err := r.Put(ctx, key, b)
	s, _ := cat.Store(v)
	if _, creates := w.counts(); !errors.Is(err, storage.ErrChunkKeyInvalid) || creates != 0 || present(t, s, objectOf(t, storage.ChunkRef{Key: key})) {
		t.Fatalf("upload under an ended session's unwritten key: %v, %d creates; want ErrChunkKeyInvalid, none", err, creates)
	}
}

// namedLayerHost is a named, bound volume under a v1.1 chunk layer (commit
// by change), as a 1.2 holder attaches it.
// claimNamedAt claims a named (born) volume's record at its exact version
// through StartAt, as holder "a" with copy id "k-a": the birth decides the
// path (layout.Start refuses a born record).
func claimNamedAt(t *testing.T, ctx context.Context, s layout.StartStore, geo layout.Geometry) layout.Head {
	t.Helper()
	born, _, err := s.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	h, err := layout.StartAt(ctx, s, "a", layout.Endpoint{}, layout.LocalRoot{Geometry: geo, ClaimID: "k-a", Fresh: true, Position: born.Position, CanStartFrom: anyStart}, layout.At{VolumeID: born.VolumeID, Gen: born.Gen})
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func namedLayerHost(t *testing.T) (*layoutHost, *storage.WALStore, storage.ChunkLayer, *LayoutRemote) {
	t.Helper()
	ctx := context.Background()
	ff := newFakeFiler()
	cat, err := NewBCatalog(ff, newFakeBlobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	geo := layout.Geometry{SizeBytes: lrBlocks * 4096, BlockSize: 4096, ChunkBytes: lrChunkBlocks * 4096}
	v := createNamed(t, ctx, cat, "v", geo)
	s0, _ := cat.Store(v)
	claimNamedAt(t, ctx, s0, geo)
	lh := &layoutHost{t: t, cat: cat, v: v, me: namedHolder, dir: t.TempDir(), ff: ff}
	s, l, r := lh.attachLevel("v.bin", true, true, 1)
	unbind := r.BindHead(lh.head())
	cutUntilDone(t, l) // the v1.1 attach's first compare
	unbind()
	return lh, s, l, r
}

// cutUntilDone cuts until a cut completes (a v1.1 attach compares the image
// over several cuts first).
func cutUntilDone(t *testing.T, l storage.ChunkLayer) storage.ChunkCutResult {
	t.Helper()
	for i := 0; ; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		res, err := l.Cut(ctx)
		cancel()
		if err == nil {
			return res
		}
		if i == 20 || !strings.Contains(err.Error(), "in_progress") {
			t.Fatalf("cut: %v", err)
		}
	}
}

// The cut after an aborted cut (or after a restart) commits: a staged key
// of the ended session is uploaded again under the new session, so every
// reference the new root changed names the committing session, and every
// byte reads back.
func TestNamedCutAfterAnAbortedCutReKeysItsStagedChunks(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(map[bool]string{false: "aborted", true: "restarted"}[restart], func(t *testing.T) {
			lh, s, l, r := namedLayerHost(t)
			unbind := r.BindHead(lh.head())
			want := map[uint32][]byte{}
			for c := uint32(0); c < 6; c++ {
				want[c*lrChunkBlocks+1] = block(byte(0x40 + c))
			}
			writeSync(t, s, want)
			created := 0
			lh.ff.failCreate = func(p string) error {
				if strings.Contains(p, "/"+layout.PoolDir+"/") {
					if created++; created > 3 {
						return errors.New("store unavailable")
					}
				}
				return nil
			}
			// The request times out with 3 chunks uploaded and the cut is
			// abandoned, its staged keys kept by the layer.
			failing, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_, err := l.Cut(failing)
			cancel()
			if err == nil || created < 3 {
				t.Fatalf("the failing cut: %v after %d pool creates; want it failed after 3", err, created)
			}
			lh.ff.failCreate = nil
			// The session ends: aborted in the record (or with the process).
			if got, err := r.AbortOpenSession(context.Background()); err != nil || got != SessionAborted {
				t.Fatalf("abort: %q %v", got, err)
			}
			if restart {
				unbind()
				_ = l.Close()
				_ = s.Close()
				s, l, r = lh.attachLevel("v.bin", false, false, 1)
			} else {
				unbind()
			}
			defer r.BindHead(lh.head())()
			res := cutUntilDone(t, l)
			if again := res.Stats.UploadedChunks; again != 6 || res.Stats.StagedChunksUsed != 0 {
				t.Fatalf("the cut after the abort uploaded %d chunks; want all 6 again (3 staged under the ended session)", again)
			}
			h := lh.head()
			if h.Current == nil || h.Activity.Kind != layout.ActIdle {
				t.Fatalf("HEAD after the cut %+v", h)
			}
			// Read back cold: a new remote, nothing in memory.
			cold, err := NewLayoutRemote(lh.cat, lh.v, namedHolder)
			if err != nil {
				t.Fatal(err)
			}
			got, err := cold.GetHead(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			var commitGen uint64
			for idx, ref := range got.Chunks {
				n := objectOf(t, ref)
				if commitGen == 0 {
					commitGen = n.SessionGen
				}
				if n.SessionGen != commitGen {
					t.Fatalf("chunk %d names session g%d; another names g%d: one cut, one session", idx, n.SessionGen, commitGen)
				}
				data, err := cold.Get(context.Background(), ref.Key)
				if err != nil {
					t.Fatalf("read back chunk %d: %v", idx, err)
				}
				lba := uint32(idx)*lrChunkBlocks + 1
				if !bytes.Equal(data[4096:8192], want[lba]) {
					t.Fatalf("chunk %d reads back other bytes", idx)
				}
			}
			if len(got.Chunks) != 6 || commitGen != h.Gen-1 {
				t.Fatalf("HEAD names %d chunks of session g%d; want 6 of the committing session g%d", len(got.Chunks), commitGen, h.Gen-1)
			}
			_ = l.Close()
			_ = s.Close()
		})
	}
}

// An object-named volume attaches only where the
// layer commits by change: at level 1, or at level 0 over a version-1 HEAD
// (the record-derived restart with the master down carries no level). A
// named volume whose HEAD is version 0 attached at level 0 is refused, typed;
// once its HEAD is version 1 it restarts at level 0 on the same disk and
// completes a cut.
func TestNamedVolumeAttachNeedsCommitByChange(t *testing.T) {
	ctx := context.Background()
	ff := newFakeFiler()
	cat, err := NewBCatalog(ff, newFakeBlobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	geo := layout.Geometry{SizeBytes: lrBlocks * 4096, BlockSize: 4096, ChunkBytes: lrChunkBlocks * 4096}
	v := createNamed(t, ctx, cat, "v", geo)
	h0, _, err := cat.ReadHead(ctx, v)
	if err != nil {
		t.Fatal(err)
	}
	if h0.Version < layout.HeadVersion1 {
		t.Fatalf("a new named volume's record is version %d; it is born at version 1", h0.Version)
	}
	// A version-0 record under names/ is refused where it is read (the codec:
	// layout.DecodeNamedHead); there is no attach gate left to ask.
	// Attached at level 1, it cuts: HEAD becomes version 1.
	s0, _ := cat.Store(v)
	claimNamedAt(t, ctx, s0, geo)
	lh := &layoutHost{t: t, cat: cat, v: v, me: namedHolder, dir: t.TempDir(), ff: ff}
	s, l, r := lh.attachLevel("v.bin", true, true, 1)
	unbind := r.BindHead(lh.head())
	writeSync(t, s, map[uint32][]byte{1: block(0x51)})
	cutUntilDone(t, l)
	unbind()
	_ = l.Close()
	_ = s.Close()
	h1 := lh.head()
	if h1.Version < layout.HeadVersion1 {
		t.Fatalf("HEAD after a level-1 cut is version %d", h1.Version)
	}
	// The same-disk restart with no level (record-derived): level 0.
	s, l, r = lh.attachLevel("v.bin", false, false, 0)
	defer r.BindHead(lh.head())()
	writeSync(t, s, map[uint32][]byte{9: block(0x52)})
	cutUntilDone(t, l)
	if h := lh.head(); h.Gen <= h1.Gen || h.Activity.Kind != layout.ActIdle {
		t.Fatalf("the level-0 restart did not complete a cut: HEAD %+v (was gen %d)", h, h1.Gen)
	}
	_ = l.Close()
	_ = s.Close()
}

// Snapshot delete at its admission on a version-1 HEAD (where admission
// writes the operation's intent): a named volume is refused before that
// write. The command and the holder both admit here.
func TestNamedSnapshotDeleteRefusedAtAdmission(t *testing.T) {
	lh, s, l, r := namedLayerHost(t)
	unbind := r.BindHead(lh.head())
	writeSync(t, s, map[uint32][]byte{1: block(0x61)})
	cutUntilDone(t, l)
	unbind()
	_ = l.Close()
	_ = s.Close()
	if h := lh.head(); h.Version < layout.HeadVersion1 {
		t.Fatalf("HEAD version %d; this case needs version 1", h.Version)
	}
	st, err := lh.cat.Store(lh.v)
	if err != nil {
		t.Fatal(err)
	}
	lh.ff.mu.Lock()
	updates, deletes, written := lh.ff.updates, lh.ff.deletes, len(lh.ff.written)
	lh.ff.mu.Unlock()
	_, err = st.AdmitSnapshotDeleteOperation(context.Background(), "req-1", "s1", SnapshotDeleteTarget(st, "s1", 0))
	lh.ff.mu.Lock()
	wrote := lh.ff.updates != updates || lh.ff.deletes != deletes || len(lh.ff.written) != written
	lh.ff.mu.Unlock()
	if !errors.Is(err, ErrNamedVolume) || wrote {
		t.Fatalf("snapshot delete admission on a named volume: %v, wrote %t; want ErrNamedVolume, no write", err, wrote)
	}
}

// Rule 2 (an unknown result reads the
// record FIRST): a record write whose reply was lost is settled at once by
// the binding, through its one serialised point, with no further cut asked:
// landed = accepted, not landed = the same write sent again at the same g; a
// read that fails because the store is away is tried again until it settles.
func TestBlock12LostReplySettledAtOnce(t *testing.T) {
	for _, c := range []struct {
		name    string
		landed  bool
		awayFor time.Duration
	}{
		{"landed, reply lost", true, 0},
		{"not landed", false, 0},
		{"landed, store away then back", true, 1500 * time.Millisecond},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx, ff, cat, v, r := namedVolume(t)
			var mu sync.Mutex
			lost, away := true, time.Time{}
			hook := func(p string) error {
				mu.Lock()
				defer mu.Unlock()
				if lost && isRecordPath(p) {
					lost = false
					if c.awayFor > 0 {
						away = time.Now().Add(c.awayFor)
					}
					return errors.New("connection reset by peer")
				}
				return nil
			}
			if c.landed {
				ff.failUpdateAfterApply = hook
			} else {
				ff.failUpdate = hook
			}
			ff.failLookup = func(p string) error {
				mu.Lock()
				defer mu.Unlock()
				if isRecordPath(p) && time.Now().Before(away) {
					return errors.New("store unavailable")
				}
				return nil
			}
			if _, err := r.Begin(ctx); err == nil {
				t.Fatal("a begin whose reply was lost reported success")
			}
			st, err := cat.Store(v)
			if err != nil {
				t.Fatal(err)
			}
			b := st.binding()
			pctx, cancel := context.WithTimeout(ctx, c.awayFor+3*time.Second)
			defer cancel()
			if err := waits.Poll(pctx, "the lost reply settled with no cut asked", 20*time.Millisecond, func(context.Context) (bool, error) { return !b.Pending(), nil }); err != nil {
				t.Fatal(err)
			}
			h, err := b.Head()
			if err != nil {
				t.Fatal(err)
			}
			stored, _, err := cat.ReadHead(ctx, v)
			if err != nil {
				t.Fatal(err)
			}
			if h.Gen != stored.Gen || h.Activity.Kind != layout.ActSnap || stored.Activity != h.Activity {
				t.Fatalf("settled view %+v; the record %+v; want the begin's session open in both", h.Activity, stored.Activity)
			}
		})
	}
}

// Reversed by the abort pair: a failed attempt ends its session. A cut
// sends k of N chunks and its attempt fails (uploads refused until its
// request times out); the next attempt aborts that session, begins a new
// one and sends all N chunks under names of the new session, each created
// once: begin, abort, begin, commit over the two attempts.
func TestNamedFailedAttemptEndsItsSession(t *testing.T) {
	const n, k = 6, 3
	lh, s, l, r := namedLayerHost(t)
	defer func() { _ = l.Close(); _ = s.Close() }()
	defer r.BindHead(lh.head())()
	w := map[uint32][]byte{}
	for c := uint32(0); c < n; c++ {
		w[c*lrChunkBlocks+2] = block(byte(0x70 + c))
	}
	writeSync(t, s, w)
	var mu sync.Mutex
	pool := map[string]int{}      // pool object name -> creates applied
	var heads []string            // HEAD write causes, in order
	failing, sentAgain := true, 0 // sentAgain: create attempts in the second attempt
	lh.ff.failCreate = func(p string) error {
		if strings.Contains(p, "/"+layout.PoolDir+"/") {
			mu.Lock()
			defer mu.Unlock()
			if failing && len(pool) >= k {
				return errors.New("store unavailable")
			}
		}
		return nil
	}
	lh.ff.stallCreate = func(p string) bool { // every create sent, an existing name's too
		if strings.Contains(p, "/"+layout.PoolDir+"/") {
			mu.Lock()
			if !failing {
				sentAgain++
			}
			mu.Unlock()
		}
		return false
	}
	lh.ff.failCreateAfterApply = func(p string) error { // applied creates only
		if strings.Contains(p, "/"+layout.PoolDir+"/") {
			mu.Lock()
			pool[path.Base(p)]++
			mu.Unlock()
		}
		return nil
	}
	lh.ff.failUpdate = func(p string) error {
		if isRecordPath(p) {
			mu.Lock()
			heads = append(heads, p)
			mu.Unlock()
		}
		return nil
	}
	attempt, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	_, err := l.Cut(attempt)
	cancel()
	mu.Lock()
	sent := len(pool)
	failing = false
	mu.Unlock()
	if err == nil || sent != k {
		t.Fatalf("the failing attempt: %v with %d objects sent; want it failed after %d", err, sent, k)
	}
	first := lh.head()
	if first.Activity.Kind != layout.ActSnap {
		t.Fatalf("after the failed attempt the session is %+v; want it still open", first.Activity)
	}
	cutUntilDone(t, l)
	h := lh.head()
	mu.Lock()
	defer mu.Unlock()
	if len(pool) != k+n || sentAgain != n {
		t.Fatalf("%d distinct pool names over the two attempts, %d creates sent by the second; want %d names and %d creates (every chunk again, under the new session)", len(pool), sentAgain, k+n, n)
	}
	for name, creates := range pool {
		if creates != 1 {
			t.Fatalf("pool object %s created %d times", name, creates)
		}
	}
	// Four record writes: begin, abort, begin, commit (the setup's no-op
	// cut ended its own session before it answered).
	if len(heads) != 4 || h.Activity.Kind != layout.ActIdle || h.Gen != first.Gen+3 {
		t.Fatalf("%d HEAD writes over the two attempts (HEAD gen %d after, %d while open); want begin, abort, begin, commit", len(heads), h.Gen, first.Gen)
	}
	got, err := r.GetHead(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for idx, ref := range got.Chunks {
		if n := objectOf(t, ref); activityName("s-", n.SessionGen) == first.Activity.Session {
			t.Fatalf("chunk %d names the failed attempt's session %s; want the new session", idx, first.Activity.Session)
		}
	}
}

// The settlement run's retirement and a new lost reply are
// serialised. The run settles a first lost reply and, about to end, is held;
// meanwhile a second record write loses its reply (no new run can start: one
// is still active). Released, that second write is settled at its own g with
// no further traffic.
func TestBlock12SecondLostReplyAtTheSettlersRetirement(t *testing.T) {
	ctx, ff, cat, v, r := namedVolume(t)
	var mu sync.Mutex
	loseNext := true
	ff.failUpdateAfterApply = func(p string) error {
		mu.Lock()
		defer mu.Unlock()
		if loseNext && isRecordPath(p) {
			loseNext = false
			return errors.New("connection reset by peer")
		}
		return nil
	}
	retiring, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	settleRetireTestHook = func() {
		once.Do(func() {
			close(retiring)
			<-release
		})
	}
	t.Cleanup(func() { settleRetireTestHook = nil })
	if _, err := r.Begin(ctx); err == nil {
		t.Fatal("a begin whose reply was lost reported success")
	}
	<-retiring // the first reply is settled; the run is about to end
	st, _ := cat.Store(v)
	b := st.binding()
	if b.Pending() {
		t.Fatal("the run retires with a reply still pending")
	}
	mu.Lock()
	loseNext = true
	mu.Unlock()
	if got, err := r.AbortOpenSession(ctx); err == nil && got == SessionAborted {
		t.Fatal("an abort whose reply was lost reported success")
	}
	if !b.Pending() {
		t.Fatal("the second write's reply is not pending")
	}
	close(release)
	pctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if err := waits.Poll(pctx, "the second lost reply settled (the retiring run took notice, or a new run started)", 20*time.Millisecond, func(context.Context) (bool, error) { return !b.Pending(), nil }); err != nil {
		t.Fatal(err)
	}
	h, err := b.Head()
	stored, _, rerr := cat.ReadHead(ctx, v)
	if err != nil || rerr != nil || h.Gen != stored.Gen || h.Activity.Kind != layout.ActIdle {
		t.Fatalf("after settlement: view %+v (%v), record gen %d (%v); want the abort settled", h.Activity, err, stored.Gen, rerr)
	}
}
