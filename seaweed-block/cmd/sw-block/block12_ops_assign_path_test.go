package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// pathRuleStore is the in-memory store behind the direct commands' dial, as
// the real client would be: it keeps the assign path the command hands it
// (the client's SetAssignPath) and, for every object the command writes,
// the path in effect and the store's sync rule for that path.
type pathRuleStore struct {
	*memChunkStore
	pm     sync.Mutex
	path   string
	set    []string
	synced map[string]bool // the store's sync rule, by assign path
	puts   []string        // the assign path in effect at each object write
}

func (s *pathRuleStore) SetAssignPath(p string) {
	s.pm.Lock()
	defer s.pm.Unlock()
	s.path = p
	s.set = append(s.set, p)
}

func (s *pathRuleStore) Put(ctx context.Context, data []byte) (string, error) {
	s.pm.Lock()
	s.puts = append(s.puts, s.path)
	s.pm.Unlock()
	return s.memChunkStore.Put(ctx, data)
}

func (s *pathRuleStore) seen() (set, puts []string) {
	s.pm.Lock()
	defer s.pm.Unlock()
	return append([]string(nil), s.set...), append([]string(nil), s.puts...)
}

// publishedImage leaves a published named image "img" (one segment and a
// root under its id) in store, written directly (not through the command's
// dial), as TestNamedStartFromAtTheCommand builds it.
func publishedImage(t *testing.T, store *memChunkStore, master string) {
	t.Helper()
	id := committedImage(t, store, master, "img")
	if code, a, out := namedCmd(t, master, "named-publish", "--name", "img", "--at", id+",2"); code != 0 || a.Outcome != "PUBLISHED" {
		t.Fatalf("publish: %d %s", code, out)
	}
}

// committedImage creates the named volume name and commits one chunk to it
// as a detached holder would (generation 2, ready to publish); it returns
// the volume's id.
func committedImage(t *testing.T, store *memChunkStore, master, name string) string {
	t.Helper()
	ctx := context.Background()
	code, a, out := namedCmd(t, master, "named-create", "--name", name, "--size-bytes", "268435456")
	if code != 0 || a.Outcome != "CREATED" {
		t.Fatalf("create: %d %s", code, out)
	}
	cat, err := chunkstore.NewBCatalog(store, store, defaultChunkPathCLI)
	if err != nil {
		t.Fatal(err)
	}
	ref, born, err := cat.OpenNamed(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	st, err := cat.Store(ref)
	if err != nil {
		t.Fatal(err)
	}
	chunk := layout.NameChunk(3, []byte("a chunk of the image"))
	chunk.SessionGen = 2
	root, segs, err := layout.BuildAt(map[uint64]layout.Ref{3: {Owner: ref.ID.String(), OwnerID: ref.ID, Chunk: chunk}}, 2)
	if err != nil {
		t.Fatal(err)
	}
	rn, rb, err := layout.NameRootAt(root, 2)
	if err != nil {
		t.Fatal(err)
	}
	for n, b := range segs {
		if err := layout.WriteObjectOnce(ctx, st, n.Path(), b, "s-2", nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := layout.WriteObjectOnce(ctx, st, rn.Path(), rb, "s-2", nil); err != nil {
		t.Fatal(err)
	}
	next := born
	next.Current, next.Position, next.Gen = &rn, 7, born.Gen+1
	if err := st.UpdateHead(ctx, born.Gen, next, layout.CauseCommit); err != nil {
		t.Fatal(err)
	}
	return a.ID
}

// THE DIRECT COMMANDS ASSIGN UNDER THE CHUNK PATH. The real command
// named-start-from, through its CLI wiring (bCatalog), writes the new
// volume's segments and root; each write must assign under --chunk-path, so
// the store's rules for that path (collection, replication, sync) govern
// them. CONTROL BOTH WAYS, with a different sync rule per path: (i) the
// chunk path's rule syncs and the empty path's does not: every write is
// synced; (ii) the converse: every write is NOT synced. Either way the rule
// that governs is the chunk path's, never the empty path's.
func TestBlock12DirectCommandsAssignUnderTheChunkPath(t *testing.T) {
	for _, c := range []struct {
		name                 string
		chunkPathSyncs, base bool
	}{
		{"the chunk path's rule syncs, the empty path's does not", true, false},
		{"the converse", false, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			inner := newMemChunkStore()
			useMemChunkStore(t, inner)
			master, _ := countMaster(t)
			publishedImage(t, inner, master)
			store := &pathRuleStore{memChunkStore: inner, synced: map[string]bool{defaultChunkPathCLI: c.chunkPathSyncs, "": c.base}}
			prev := dialChunkFiler
			dialChunkFiler = func(string, link.TLSFiles) (chunkstore.Filer, func() error, error) {
				return store, func() error { return nil }, nil
			}
			t.Cleanup(func() { dialChunkFiler = prev })
			code, a, out := namedCmd(t, master, "named-start-from", "--name", "w", "--image", "img")
			if code != 0 || a.Outcome != "CREATED" {
				t.Fatalf("the start from the image: %d %s", code, out)
			}
			set, puts := store.seen()
			if len(puts) == 0 {
				t.Fatal("fixture: the start from the image wrote no object")
			}
			for i, p := range puts {
				if p != defaultChunkPathCLI {
					t.Fatalf("object write %d of %d assigned under %q (the client was handed %q); want the chunk path %q, whose rules govern the volume", i+1, len(puts), p, set, defaultChunkPathCLI)
				}
				if store.synced[p] != c.chunkPathSyncs {
					t.Fatalf("object write %d followed the sync rule %t; want the chunk path's %t", i+1, store.synced[p], c.chunkPathSyncs)
				}
			}
			t.Logf("named-start-from wrote %d object(s), each assigned under %q (sync rule %t)", len(puts), defaultChunkPathCLI, c.chunkPathSyncs)
		})
	}
}

// THE SECOND FAMILY, the legacy snapshot delete: the real command
// snapshot-delete on a version-1 volume admits an operation and stages the
// delete's intent list page, an object; it too must assign under
// --chunk-path. The legacy effect is checked unchanged: the snapshot is gone
// and the record names the intent list.
func TestBlock12LegacySnapshotDeleteAssignsUnderTheChunkPath(t *testing.T) {
	ctx := context.Background()
	inner := newMemChunkStore()
	useMemChunkStore(t, inner)
	cat, err := chunkstore.NewBCatalog(inner, inner, defaultChunkPathCLI)
	if err != nil {
		t.Fatal(err)
	}
	id, err := layout.NewVolumeID()
	if err != nil {
		t.Fatal(err)
	}
	v := chunkstore.VolumeRef{Name: "legacy", ID: id}
	if _, err := cat.CreateVolume(ctx, v, layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}); err != nil {
		t.Fatal(err)
	}
	st, err := cat.Store(v)
	if err != nil {
		t.Fatal(err)
	}
	root, segments, err := layout.Build(map[uint64]layout.Ref{})
	if err != nil {
		t.Fatal(err)
	}
	rn, err := layout.PrepareRoot(ctx, st, root, segments, "seed")
	if err != nil {
		t.Fatal(err)
	}
	h, _, err := st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	h.Version = layout.HeadVersion1
	h.Snapshots = map[string]layout.Snapshot{"daily": {Root: rn, Gen: 2}}
	if err := st.UpdateHead(ctx, h.Gen, h, layout.CauseSnapshotUnchanged); err != nil {
		t.Fatal(err)
	}
	store := &pathRuleStore{memChunkStore: inner, synced: map[string]bool{defaultChunkPathCLI: true, "": false}}
	prev := dialChunkFiler
	dialChunkFiler = func(string, link.TLSFiles) (chunkstore.Filer, func() error, error) {
		return store, func() error { return nil }, nil
	}
	t.Cleanup(func() { dialChunkFiler = prev })
	if code, out, _ := runChunk(cliArgs("snapshot-delete", volArgs("volume", v), []string{"--name", "daily"})...); code != 0 {
		t.Fatalf("the legacy snapshot delete: %d %q", code, out)
	}
	set, puts := store.seen()
	if len(puts) == 0 {
		t.Fatal("fixture: the legacy snapshot delete wrote no object (no intent page)")
	}
	for i, p := range puts {
		if p != defaultChunkPathCLI {
			t.Fatalf("object write %d of %d assigned under %q (the client was handed %q); want the chunk path %q", i+1, len(puts), p, set, defaultChunkPathCLI)
		}
	}
	after, _, err := st.ReadHead(ctx)
	if err != nil || len(after.Snapshots) != 0 || after.List == nil {
		t.Fatalf("the legacy delete's effect changed: snapshots %d, list %v (%v); want none and the intent list named", len(after.Snapshots), after.List, err)
	}
	t.Logf("snapshot-delete wrote %d intent object(s), each assigned under %q", len(puts), defaultChunkPathCLI)
}

// requiringStore is the in-memory store with the real client's store-sync
// behaviour: once told to require the store's sync, an upload whose rule
// (by write number) does not fsync is refused as the real client refuses
// it, before it is kept.
type requiringStore struct {
	*memChunkStore
	mu       sync.Mutex
	required bool
	syncs    func(n int) bool // the store's rule at the n-th upload (1-based)
	puts     int              // uploads kept
	tried    int              // uploads asked
	taken    int              // tried at the last take
}

func (s *requiringStore) SetAssignPath(string) {}

func (s *requiringStore) SetRequireStoreSync(on bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.required = on
}

func (s *requiringStore) Put(ctx context.Context, data []byte) (string, error) {
	s.mu.Lock()
	s.tried++
	refuse := s.required && !s.syncs(s.tried)
	if !refuse {
		s.puts++
	}
	s.mu.Unlock()
	if refuse {
		return "", &chunkstore.CatalogError{Code: chunkstore.CodeStoreNotSynced, Retryable: true, Err: storage.ErrChunkStoreNotSynced, Message: "the filer's storage rule does not fsync"}
	}
	return s.memChunkStore.Put(ctx, data)
}

// take returns whether a client required the store's sync and the uploads
// asked since the last take, and starts the next count.
func (s *requiringStore) take() (required bool, tried int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	required, tried = s.required, s.tried-s.taken
	s.required, s.taken = false, s.tried
	return required, tried
}

func (s *requiringStore) counts() (required bool, tried, puts int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.required, s.tried, s.puts
}

func useRequiringStore(t *testing.T, s *requiringStore) {
	t.Helper()
	prev := dialChunkFiler
	dialChunkFiler = func(string, link.TLSFiles) (chunkstore.Filer, func() error, error) {
		return s, func() error { return nil }, nil
	}
	t.Cleanup(func() { dialChunkFiler = prev })
}

// named-start-from under a store rule that changes mid-start. The store's rule
// syncs for the first segment and not from the root on: segment 1 posted,
// the root refused, NO birth record, the segment kept as an orphan, and the
// answer the typed store_not_synced. The rule false from the start: nothing
// posted, no birth. True throughout: it starts.
func TestBlock12NamedStartFromUnderAStoreThatDoesNotSync(t *testing.T) {
	for _, c := range []struct {
		name    string
		syncs   func(int) bool
		started bool
		puts    int
	}{
		{"the first segment synced, the root not", func(n int) bool { return n == 1 }, false, 1},
		{"no rule from the start", func(int) bool { return false }, false, 0},
		{"synced throughout", func(int) bool { return true }, true, 2},
	} {
		t.Run(c.name, func(t *testing.T) {
			inner := newMemChunkStore()
			useMemChunkStore(t, inner)
			master, _ := countMaster(t)
			publishedImage(t, inner, master)
			store := &requiringStore{memChunkStore: inner, syncs: c.syncs}
			useRequiringStore(t, store)
			code, a, out := namedCmd(t, master, "named-start-from", "--name", "w", "--image", "img")
			required, tried, puts := store.counts()
			if !required {
				t.Fatal("named-start-from's store client was not told to require the store's sync")
			}
			cat, err := chunkstore.NewBCatalog(inner, inner, defaultChunkPathCLI)
			if err != nil {
				t.Fatal(err)
			}
			_, _, oerr := cat.OpenNamed(context.Background(), "w")
			if c.started {
				if code != 0 || a.Outcome != "CREATED" || oerr != nil || puts != c.puts {
					t.Fatalf("a start under a syncing rule: exit %d %s, record %v, %d upload(s); want CREATED with %d", code, out, oerr, puts, c.puts)
				}
				return
			}
			if code == 0 || chunkErrorOut(t, out).Code != chunkstore.CodeStoreNotSynced {
				t.Fatalf("a start under a rule that does not fsync: exit %d %s; want the typed store_not_synced", code, out)
			}
			if !errors.Is(oerr, layout.ErrHeadAbsent) {
				t.Fatalf("a refused start left a birth record (%v); want none", oerr)
			}
			if puts != c.puts {
				t.Fatalf("a refused start kept %d upload(s) of %d asked; want %d (the orphan segment, if any, is retained)", puts, tried, c.puts)
			}
			t.Logf("refused start: %d upload(s) kept (an orphan when 1), %d asked, no birth; answer %s", puts, tried, chunkErrorOut(t, out).Code)
		})
	}
}

// namedVerbs is the registry the census covers: every named verb the
// chunk command dispatches (read from its dispatch in chunk.go) and the
// direct detach of a named volume (detach --named-volume).
func namedVerbs(t *testing.T) []string {
	t.Helper()
	src, err := os.ReadFile("chunk.go")
	if err != nil {
		t.Fatal(err)
	}
	var verbs []string
	for _, m := range regexp.MustCompile(`case "(named-[a-z-]+)":`).FindAllStringSubmatch(string(src), -1) {
		verbs = append(verbs, m[1])
	}
	detach, err := os.ReadFile("chunk_named_detach.go")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(detach), `fs.StringVar(&n.name, "named-volume"`) {
		verbs = append(verbs, "detach --named-volume")
	}
	sort.Strings(verbs)
	return verbs
}

// censusUse is what one verb did in the census: its exit, whether its
// store client required the store's sync, and the uploads it asked.
type censusUse struct {
	exit     int
	required bool
	uploads  int
}

// censusFindings checks the census against the registry: every registered
// verb ran to success; a verb that uploaded is a declared writer and its
// client required the store's sync; a declared writer did upload.
func censusFindings(registry []string, writers map[string]bool, used map[string]censusUse) []string {
	var out []string
	for _, v := range registry {
		u, ok := used[v]
		switch {
		case !ok:
			out = append(out, v+": not covered by the census")
		case u.exit != 0:
			out = append(out, fmt.Sprintf("%s: exit %d; the census needs its successful path", v, u.exit))
		case u.uploads > 0 && !writers[v]:
			out = append(out, fmt.Sprintf("%s: %d upload(s), not a declared writer", v, u.uploads))
		case writers[v] && (u.uploads == 0 || !u.required):
			out = append(out, fmt.Sprintf("%s: a declared writer with %d upload(s), required %t", v, u.uploads, u.required))
		}
	}
	return out
}

// Which named commands write objects: of the named commands (the registry above,
// so a new verb is covered or the census fails), ONLY named-start-from writes
// objects, and only through a client that requires the store's sync. Each
// verb runs its SUCCESSFUL path: named-create, named-publish (an image
// committed to it), named-images, named-list, named-restore-show, named-start-from,
// named-delete (at its version), and the direct detach of a named volume
// (the record read first: detached at its own token answers with nothing
// written and no process asked).
func TestBlock12OnlyNamedStartFromWritesNamedObjects(t *testing.T) {
	inner := newMemChunkStore()
	useMemChunkStore(t, inner)
	master, _ := countMaster(t)
	publishedImage(t, inner, master)
	toPublish := committedImage(t, inner, master, "p")
	detached := cliNamedVolume(t, inner, "d") // claimed at epoch 1, detached
	var asked atomic.Int64
	holder := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { asked.Add(1) }))
	defer holder.Close()
	store := &requiringStore{memChunkStore: inner, syncs: func(int) bool { return true }}
	useRequiringStore(t, store)

	used := map[string]censusUse{}
	run := func(verb string, args ...string) {
		t.Helper()
		store.take()
		var code int
		var out string
		if verb == "detach --named-volume" {
			var errOut string
			code, out, errOut = runChunkWithin(t, 30*time.Second, append([]string{"detach"}, args...)...)
			out += errOut
		} else {
			code, _, out = namedCmd(t, master, verb, args...)
		}
		required, tried := store.take()
		used[verb] = censusUse{exit: code, required: required, uploads: tried}
		t.Logf("%s: exit %d, %d upload(s) asked, sync required %t", verb, code, tried, required)
		if code != 0 {
			t.Logf("%s answered: %s", verb, out)
		}
	}
	code, created, out := namedCmd(t, master, "named-create", "--name", "c", "--size-bytes", "268435456")
	if code != 0 {
		t.Fatalf("fixture create: %d %s", code, out)
	}
	run("named-create", "--name", "c2", "--size-bytes", "268435456")
	run("named-publish", "--name", "p", "--at", toPublish+",2")
	run("named-images")
	run("named-list")
	run("named-restore-show", "--name", "img")
	run("named-start-from", "--name", "w", "--image", "img")
	run("named-delete", "--name", "c", "--at", created.ID+","+strconv.FormatUint(created.Gen, 10))
	run("detach --named-volume", "--volume", "d", "--named-volume", "d", "--at", detached.ID.String()+",1",
		"--chunk-filer", "filer:18888", "--status-addr", holder.URL, "--timeout", "2s")
	if asked.Load() != 0 {
		t.Fatalf("the direct detach of a detached record asked the holder %d time(s); want none (the record is read first)", asked.Load())
	}

	registry := namedVerbs(t)
	if len(registry) < 7 {
		t.Fatalf("the registry read %v; want the six named verbs and the direct detach", registry)
	}
	if f := censusFindings(registry, map[string]bool{"named-start-from": true}, used); len(f) > 0 {
		t.Fatalf("the census: %v", f)
	}
}

// The census check above is not vacuous. With the census's
// own observations, a registry that gains a verb the census does not run is
// a finding, and so is a census whose declared writers omit named-start-from
// (the one verb that uploads), and so is a verb that exits non-zero.
func TestBlock12NamedCensusCatchesAMissingVerbAndAnOmittedWriter(t *testing.T) {
	used := map[string]censusUse{
		"named-create":     {},
		"named-start-from": {required: true, uploads: 2},
		"named-delete":     {},
	}
	registry := []string{"named-create", "named-delete", "named-start-from"}
	writers := map[string]bool{"named-start-from": true}
	if f := censusFindings(registry, writers, used); len(f) != 0 {
		t.Fatalf("a complete census: %v; want no finding", f)
	}
	if f := censusFindings(append(registry, "named-future"), writers, used); len(f) != 1 || !strings.Contains(f[0], "named-future: not covered") {
		t.Fatalf("a registry with a verb the census does not run: %v; want that verb named", f)
	}
	if f := censusFindings(registry, map[string]bool{}, used); len(f) != 1 || !strings.Contains(f[0], "named-start-from") {
		t.Fatalf("declared writers omitting named-start-from: %v; want it named", f)
	}
	failed := map[string]censusUse{"named-create": {}, "named-start-from": {required: true, uploads: 2}, "named-delete": {exit: 1}}
	if f := censusFindings(registry, writers, failed); len(f) != 1 || !strings.Contains(f[0], "named-delete: exit 1") {
		t.Fatalf("a verb that exited 1: %v; want it named", f)
	}
}
