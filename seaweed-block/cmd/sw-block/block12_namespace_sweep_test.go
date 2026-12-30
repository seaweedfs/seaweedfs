package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/retain"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
)

// THE NAMESPACE IS CHOSEN BY THE CALLER's WORDS (a stated
// limit with a rule): a pre-1.2 volume and a 1.2 named volume may carry
// the SAME NAME (the named create checks only names/<name>). No command
// tries one namespace and falls back to the other: a LEGACY verb never lists
// or reads names/, a NAMED verb (named-create, named-delete, named-publish,
// named-start-from, named-images, named-list, detach --named-volume) never
// asks the master.
//
// ONE SWEEP: with the name "n" present in BOTH namespaces (a fresh store per
// row), EVERY legacy verb that takes a name leaves the named volume's record
// bytes and its objects under ids/<id> unchanged, and EVERY named verb makes
// zero master calls and leaves the old volume's directory unchanged. The
// sweep fails when a verb is added to the dispatch without a row, and when a
// new file of this command dials the store.
//
// STATIC ROWS (no command of this binary): the master's DeleteVolume
// (core/host/master/services.go) deletes only the master's own lifecycle
// rows, and CSI DeleteVolume (core/csi) asks the master; neither package has
// a store writer: TestRecordWriterCensus (core/frontend/chunkstore) fails any
// store-writer call outside the store package.
func TestBlock12NamespaceSweepEachNamesakeUntouched(t *testing.T) {
	planVolumes := filepath.Join(t.TempDir(), "volumes.json") // for recover-plan
	if err := os.WriteFile(planVolumes, []byte(`[{"id":"00000000000000000000000000000001","args":["--nvme-subsysnqn","nqn.2024-01.io.test:a"]}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	planTarget := filepath.Join(t.TempDir(), "target.json")
	if err := os.WriteFile(planTarget, []byte(listOf()), 0o600); err != nil {
		t.Fatal(err)
	}
	type row struct {
		verb   string
		named  bool
		absent bool // a named verb on a name present only as a pre-1.2 volume
		args   func(f sweepFixture) []string
		prep   func(t *testing.T, f sweepFixture)             // before the verb runs
		check  func(t *testing.T, f sweepFixture, out string) // the verb did its own namespace's work
	}
	legacy := func(verb string, extra ...string) row {
		return row{verb: verb, args: func(f sweepFixture) []string {
			return cliArgs(verb, append([]string{"--volume", "n"}, extra...))
		}}
	}
	status := func(verb string, extra ...string) row { // a holder's verb: the status address, never the store
		return row{verb: verb, args: func(f sweepFixture) []string {
			return append([]string{verb, "--volume", "n", "--status-addr", f.holder}, extra...)
		}}
	}
	rows := []row{
		status("cut", "--timeout", "2s"),
		status("snapshot", "--name", "s1", "--request-id", "r1", "--timeout", "2s"),
		status("detach", "--timeout", "2s"),
		status("attach", "--at", "i,1", "--expect", "none", "--host", "h", "--timeout", "2s"),
		status("attach-show", "--timeout", "2s"),
		legacy("snapshots"),
		legacy("snapshot-delete", "--name", "daily", "--request-id", "r2"),
		legacy("show"),
		legacy("usage"),
		{verb: "retain", args: func(f sweepFixture) []string { return cliArgs("retain", []string{"--volume", "n"}) },
			prep: dueLegacyVictims, check: dueRetired},
		legacy("verify", "--timeout", "5s"),
		{verb: "release", args: func(f sweepFixture) []string {
			return cliArgs("release", []string{"--source", "n", "--target", "t"})
		}},
		{verb: "restore", args: func(f sweepFixture) []string {
			return cliArgs("restore", []string{"--source", "n", "--target", "t", "--snapshot", "daily"})
		}},
		{verb: "volume-delete", args: func(f sweepFixture) []string {
			return []string{"volume-delete", "--chunk-filer", "filer:18888", "--master", f.lifecycle, "--volume", "n", "--request-id", "r3", "--timeout", "2s"}
		}},
		{verb: "named-create", named: true, args: func(f sweepFixture) []string {
			return []string{"named-create", "--chunk-filer", "filer:18888", "--master", f.master, "--name", "n", "--size-bytes", "262144"}
		}},
		{verb: "named-delete", named: true, args: func(f sweepFixture) []string {
			return []string{"named-delete", "--chunk-filer", "filer:18888", "--master", f.master, "--name", "n", "--at", f.namedAt}
		}},
		{verb: "detach", named: true, args: func(f sweepFixture) []string {
			return []string{"detach", "--volume", "n", "--status-addr", f.holder, "--named-volume", "n", "--chunk-filer", "filer:18888",
				"--at", f.named.ID.String() + ",1", "--timeout", "2s"}
		}},
		{verb: "named-publish", named: true, args: func(f sweepFixture) []string {
			return []string{"named-publish", "--chunk-filer", "filer:18888", "--master", f.master, "--name", "n", "--at", f.namedAt}
		}},
		{verb: "named-restore-show", named: true, args: func(f sweepFixture) []string { // A read of the named record by name
			return []string{"named-restore-show", "--chunk-filer", "filer:18888", "--master", f.master, "--name", "n"}
		}},
		{verb: "named-images", named: true, args: func(f sweepFixture) []string { // A read of the records under names/; it takes no name
			return []string{"named-images", "--chunk-filer", "filer:18888", "--master", f.master}
		}},
		{verb: "named-list", named: true, args: func(f sweepFixture) []string { // As named-images: a read of the records, no name
			return []string{"named-list", "--chunk-filer", "filer:18888", "--master", f.master}
		}},
		{verb: "recover-plan", named: true, args: func(f sweepFixture) []string { // As named-list: a read of the records, by their holder
			return []string{"recover-plan", "--chunk-filer", "filer:18888", "--holder", "d1:0123456789abcdef", "--to-disk", targetDisk,
				"--target-list", planTarget, "--volumes", planVolumes, "--out", planVolumes + ".plan"}
		}},
		{verb: "named-start-from", named: true, args: func(f sweepFixture) []string { // N is not an image: refused, and by the named record
			return []string{"named-start-from", "--chunk-filer", "filer:18888", "--master", f.master, "--name", "fresh", "--image", "n"}
		}},
		// "m" exists ONLY as a pre-1.2 volume: a named verb answers not
		// found from names/ alone; it never falls back to the master.
		{verb: "named-delete", named: true, absent: true, args: func(f sweepFixture) []string {
			return []string{"named-delete", "--chunk-filer", "filer:18888", "--master", f.master, "--name", "m", "--at", f.namedAt}
		}},
		{verb: "detach", named: true, absent: true, args: func(f sweepFixture) []string {
			return []string{"detach", "--volume", "m", "--status-addr", f.holder, "--named-volume", "m", "--chunk-filer", "filer:18888",
				"--at", f.named.ID.String() + ",1", "--timeout", "2s"}
		}},
		{verb: "named-publish", named: true, absent: true, args: func(f sweepFixture) []string {
			return []string{"named-publish", "--chunk-filer", "filer:18888", "--master", f.master, "--name", "m", "--at", f.namedAt}
		}},
		{verb: "named-restore-show", named: true, absent: true, args: func(f sweepFixture) []string { // An old volume has no named record to show
			return []string{"named-restore-show", "--chunk-filer", "filer:18888", "--master", f.master, "--name", "m"}
		}},
		{verb: "named-start-from", named: true, absent: true, args: func(f sweepFixture) []string { // An old volume is no image
			return []string{"named-start-from", "--chunk-filer", "filer:18888", "--master", f.master, "--name", "fresh", "--image", "m"}
		}},
	}

	// Every verb of the dispatch has a row.
	covered := map[string]bool{}
	for _, r := range rows {
		covered[r.verb] = true
	}
	for _, v := range dispatchVerbs(t) {
		if !covered[v] {
			t.Errorf("ops chunk %s has no row in the namespace sweep: say which namespace its words choose and add it", v)
		}
	}

	for _, r := range rows {
		name := r.verb + map[bool]string{false: " (legacy)", true: " (named)"}[r.named]
		if r.absent {
			name = r.verb + " (named, the name only pre-1.2)"
		}
		t.Run(name, func(t *testing.T) {
			f := newSweepFixture(t, r.named)
			if r.prep != nil {
				r.prep(t, f)
			}
			namedBefore, legacyBefore := f.sides(t)
			code, out, errOut := runChunkWithin(t, 30*time.Second, r.args(f)...)
			if r.check != nil {
				r.check(t, f, out)
			}
			namedAfter, legacyAfter := f.sides(t)
			t.Logf("SWEEP %s: exit %d %s", name, code, strings.TrimSpace(sweepLine(out+errOut)))
			if strings.Contains(out+errOut, `"code":"bad_request"`) || !r.absent && strings.Contains(out+errOut, "volume_not_found") {
				t.Fatalf("the row never reached its namespace (refused at its arguments or its resolve): %s %s", out, errOut)
			}
			if r.named {
				if n := f.masterCalls.Load(); n != 0 {
					t.Fatalf("a named verb asked the master %d times (exit %d: %s %s)", n, code, out, errOut)
				}
				if r.absent && (code == 0 || !strings.Contains(out+errOut, `no named volume \"m\"`)) {
					t.Fatalf("a named verb on a name absent under names/: exit %d %s %s; want not found", code, out, errOut)
				}
				if legacyAfter != legacyBefore {
					t.Fatalf("a named verb changed the old volume's directory (exit %d: %s %s):\nbefore:\n%s\nafter:\n%s", code, out, errOut, legacyBefore, legacyAfter)
				}
				return
			}
			for _, d := range f.namedReads() {
				t.Fatalf("a legacy verb read the 1.2 namespace (%s): it must never list or read names/ or the 1.2 volume's objects (exit %d: %s)", d, code, sweepLine(out+errOut))
			}
			if namedAfter != namedBefore {
				t.Fatalf("a legacy verb changed the 1.2 volume's record or objects (exit %d: %s %s):\nbefore:\n%s\nafter:\n%s", code, out, errOut, namedBefore, namedAfter)
			}
		})
	}
}

// sweepFixture is one store holding the name "n" in both namespaces.
type sweepFixture struct {
	store       *memChunkStore
	named       chunkstore.VolumeRef // the 1.2 volume (names/n, ids/<id>/)
	old         chunkstore.VolumeRef // the pre-1.2 volume of the same name
	namedAt     string               // its version, <id>,<generation>
	holder      string               // a holder's status address: counts, answers 409
	lifecycle   string               // a fake master's lifecycle service (legacy rows)
	master      string               // a master address that counts connections (named rows)
	masterCalls *atomic.Int64
	reads       *sweepReads // every directory a command looked up or listed
}

// sweepReads records the directories a command reads through the store.
type sweepReads struct {
	mu   sync.Mutex
	dirs []string
}

// sweepFiler is the fixture's store as a command dials it: reads recorded.
type sweepFiler struct {
	*memChunkStore
	reads *sweepReads
}

func (s *sweepFiler) note(dir string) {
	s.reads.mu.Lock()
	s.reads.dirs = append(s.reads.dirs, dir)
	s.reads.mu.Unlock()
}

func (s *sweepFiler) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	s.note(path.Join(dir, name))
	return s.memChunkStore.LookupEntry(ctx, dir, name)
}

func (s *sweepFiler) ListEntries(ctx context.Context, dir, prefix, startAfter string, limit uint32) ([]*filerpb.Entry, error) {
	s.note(dir)
	return s.memChunkStore.ListEntries(ctx, dir, prefix, startAfter, limit)
}

func newSweepFixture(t *testing.T, named bool) sweepFixture {
	t.Helper()
	store := newMemChunkStore()
	useMemChunkStore(t, store)
	f := sweepFixture{store: store, masterCalls: &atomic.Int64{}, reads: &sweepReads{}}
	old := cliVolume(t, store, "n", "daily") // the pre-1.2 volume, with a snapshot; the master resolves "n" to it
	cliDetach(t, store, old)
	onlyOld := cliVolume(t, store, "m", "daily") // a pre-1.2 name with no 1.2 namesake
	testIDs.Store("m", onlyOld.ID)
	testIDs.Store("n", old.ID)
	f.old = old
	tid, err := layout.NewVolumeID() // restore's and release's target, known to the master, not created
	if err != nil {
		t.Fatal(err)
	}
	testIDs.Store("t", tid)
	f.named = cliNamedVolume(t, store, "n") // the 1.2 volume of the same name: Detached, one chunk
	f.namedAt = f.named.ID.String() + "," + strconv.FormatUint(namedRecord(t, store, "n").Gen, 10)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`{"code":"named_request_unchecked","message":"sweep holder","retryable":false}`))
	}))
	t.Cleanup(srv.Close)
	f.holder = srv.URL
	prevDial := dialChunkFiler
	dialChunkFiler = func(string, link.TLSFiles) (chunkstore.Filer, func() error, error) {
		return &sweepFiler{memChunkStore: store, reads: f.reads}, func() error { return nil }, nil
	}
	t.Cleanup(func() { dialChunkFiler = prevDial })
	if named {
		f.master, f.masterCalls = countMaster(t)
	} else {
		f.lifecycle = startFakeLifecycle(t, &fakeLifecycle{})
	}
	return f
}

// namedReads are the recorded reads of names/ or of the 1.2 volume's objects.
func (f sweepFixture) namedReads() []string {
	f.reads.mu.Lock()
	defer f.reads.mu.Unlock()
	recordDir := path.Join(defaultChunkPathCLI, layout.NamedRecordDir)
	objects := path.Join(defaultChunkPathCLI, layout.NamedObjectsDir, f.named.ID.String())
	var out []string
	for _, d := range f.reads.dirs {
		if d == recordDir || strings.HasPrefix(d, recordDir+"/") || d == objects || strings.HasPrefix(d, objects+"/") {
			out = append(out, d)
		}
	}
	return out
}

// sides renders the store as two texts: the 1.2 volume (its record and every
// entry under ids/<id>) and everything else (the old volume's directory and
// whatever else a legacy verb keeps there). Each entry: path, directory
// flag, content digest, extended attributes.
func (f sweepFixture) sides(t *testing.T) (named, rest string) {
	t.Helper()
	ctx := context.Background()
	base := defaultChunkPathCLI
	recordDir := path.Join(base, layout.NamedRecordDir)
	objects := path.Join(base, layout.NamedObjectsDir, f.named.ID.String())
	var n, r []string
	var walk func(dir string)
	walk = func(dir string) {
		es, err := f.store.ListEntries(ctx, dir, "", "", 100000)
		if err != nil {
			return // an absent directory has no entries
		}
		for _, e := range es {
			p := path.Join(dir, e.Name)
			keys := make([]string, 0, len(e.Extended))
			for k := range e.Extended {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			ext := make([]string, 0, len(keys))
			for _, k := range keys {
				ext = append(ext, k+"="+fmt.Sprintf("%x", sha256.Sum256(e.Extended[k])))
			}
			// The data an entry names: each chunk's file id, offset and size,
			// and the bytes stored under that id.
			refs := make([]string, 0, len(e.Chunks))
			for _, c := range e.Chunks {
				data, err := f.store.Get(ctx, c.FileId)
				if err != nil {
					data = []byte("unreadable: " + err.Error())
				}
				refs = append(refs, fmt.Sprintf("%s@%d+%d:%x", c.FileId, c.Offset, c.Size, sha256.Sum256(data)))
			}
			line := fmt.Sprintf("%s dir=%t content=%x ext=[%s] chunks=[%s]", p, e.IsDirectory, sha256.Sum256(e.Content), strings.Join(ext, " "), strings.Join(refs, " "))
			if p == recordDir || strings.HasPrefix(p, recordDir+"/") || p == objects || strings.HasPrefix(p, objects+"/") {
				n = append(n, line)
			} else {
				r = append(r, line)
			}
			if e.IsDirectory {
				walk(p)
			}
		}
	}
	walk(base)
	sort.Strings(n)
	sort.Strings(r)
	if len(n) == 0 {
		t.Fatal("the sweep's fixture has no 1.2 volume entries")
	}
	return strings.Join(n, "\n"), strings.Join(r, "\n")
}

var sweepDeclaration = regexp.MustCompile(`func\s+(\([^)]*\)\s*)?[A-Za-z_][A-Za-z0-9_]*\(`)

// dispatchVerbs reads the verbs of runOpsChunk's switch from chunk.go, and
// checks that only the known files of this command dial the store (a new
// file that does is a new way in, with no row here).
func dispatchVerbs(t *testing.T) []string {
	t.Helper()
	b, err := os.ReadFile("chunk.go")
	if err != nil {
		t.Fatal(err)
	}
	src := string(b)
	start := strings.Index(src, "func runOpsChunk(")
	if start < 0 {
		t.Fatal("runOpsChunk is gone from chunk.go: point the sweep at its successor")
	}
	body := src[start:]
	if end := strings.Index(body[1:], "\nfunc "); end >= 0 {
		body = body[:end+1]
	}
	var verbs []string
	for _, m := range regexp.MustCompile(`case "([a-z-]+)":`).FindAllStringSubmatch(body, -1) {
		verbs = append(verbs, m[1])
	}
	if len(verbs) == 0 {
		t.Fatal("no verbs read from runOpsChunk")
	}
	dialers := map[string]bool{}
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range files {
		if strings.HasSuffix(p, "_test.go") {
			continue
		}
		c, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range strings.Split(string(c), "\n") {
			code, _, _ := strings.Cut(line, "//")
			code = sweepDeclaration.ReplaceAllString(code, "func ") // a declared name is not a call; a one-line body still counts
			if strings.Contains(code, "dialChunkFiler(") || strings.Contains(code, "bCatalog(") {
				dialers[p] = true
			}
		}
	}
	// host.go is no verb: it reads one record by name (TestTheHostReadsTheRecordAndWritesNothing).
	want := map[string]bool{"host.go": true, "chunk_b.go": true, "chunk_named_detach.go": true, "chunk_verify.go": true, "shell_check.go": true}
	for p := range dialers {
		if !want[p] {
			t.Errorf("%s dials the store: a way into the store with no row in the namespace sweep", p)
		}
	}
	for p := range want {
		if !dialers[p] {
			t.Errorf("%s no longer dials the store: update the sweep's list", p)
		}
	}
	return verbs
}

func sweepLine(s string) string {
	s, _, _ = strings.Cut(strings.TrimSpace(s), "\n")
	if len(s) > 200 {
		s = s[:200]
	}
	return s
}

// dueLegacyVictims makes the pre-1.2 volume's retention DUE: two more
// snapshots than its policy keeps (keep the newest one), so the CLI's retain
// really retires. (Which retire function runs is pinned where the two
// differ, a legacy record with an open session:
// TestRetainOnALegacyVolumeUsesTheUnnamedRetire, core/frontend/chunkstore.)
func dueLegacyVictims(t *testing.T, f sweepFixture) {
	t.Helper()
	ctx := context.Background()
	cat, err := chunkstore.NewBCatalog(f.store, f.store, defaultChunkPathCLI)
	if err != nil {
		t.Fatal(err)
	}
	if err := cat.SetRetention(ctx, f.old, retain.Policy{KeepNewest: 1, KeepYoungerNs: 1}); err != nil {
		t.Fatal(err)
	}
	s, err := cat.Store(f.old)
	if err != nil {
		t.Fatal(err)
	}
	h, _, err := s.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	daily, ok := h.Snapshots["daily"]
	if !ok {
		t.Fatal("fixture: the old volume has no daily snapshot")
	}
	next := h
	next.Snapshots = map[string]layout.Snapshot{}
	for n, sn := range h.Snapshots {
		next.Snapshots[n] = sn
	}
	for i, n := range []string{"old-1", "old-2"} {
		sn := daily
		sn.Meta.CreatedNs = int64(i + 1) // older than daily's stamp below: these are the due ones
		next.Snapshots[n] = sn
	}
	d := next.Snapshots["daily"]
	d.Meta.CreatedNs = 1000
	next.Snapshots["daily"] = d
	if err := s.UpdateHead(ctx, h.Gen, next, layout.CauseCommit); err != nil {
		t.Fatalf("fixture: the due snapshots: %v", err)
	}
}

// unnamedRetireRan: the CLI's retain retired the two due snapshots of the
// old volume, refusing none, and kept the newest.
func dueRetired(t *testing.T, f sweepFixture, out string) {
	t.Helper()
	var res struct {
		Deleted []string `json:"deleted"`
		Refused []string `json:"refused"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &res); err != nil {
		t.Fatalf("retain answered no result: %q (%v)", out, err)
	}
	sort.Strings(res.Deleted)
	if strings.Join(res.Deleted, ",") != "old-1,old-2" || len(res.Refused) != 0 {
		t.Fatalf("retain on the old volume deleted %v and refused %v; want old-1 and old-2 retired and none refused", res.Deleted, res.Refused)
	}
	cat, err := chunkstore.NewBCatalog(f.store, f.store, defaultChunkPathCLI)
	if err != nil {
		t.Fatal(err)
	}
	h, _, err := cat.ReadHead(context.Background(), f.old)
	if err != nil {
		t.Fatal(err)
	}
	if _, kept := h.Snapshots["daily"]; !kept || len(h.Snapshots) != 1 {
		t.Fatalf("the old volume after retain: %d snapshots (daily kept %t); want daily only", len(h.Snapshots), kept)
	}
}

// The sweep's comparison sees the data an entry names, not only its content
// and attributes: a 1.2 object whose stored bytes change, or whose chunk
// names another file id with the same entry otherwise, changes the named
// side's text.
func TestBlock12NamespaceSweepComparesChunkData(t *testing.T) {
	ctx := context.Background()
	for _, change := range []string{"blob bytes", "chunk file id"} {
		t.Run(change, func(t *testing.T) {
			f := newSweepFixture(t, false)
			before, _ := f.sides(t)
			objects := path.Join(defaultChunkPathCLI, layout.NamedObjectsDir, f.named.ID.String())
			var dir string
			var target *filerpb.Entry
			var find func(d string)
			find = func(d string) {
				es, _ := f.store.ListEntries(ctx, d, "", "", 100000)
				for _, e := range es {
					if target != nil {
						return
					}
					if e.IsDirectory {
						find(path.Join(d, e.Name))
					} else if len(e.Chunks) > 0 {
						dir, target = d, e
					}
				}
			}
			find(objects)
			if target == nil {
				t.Fatal("fixture: no 1.2 object with chunk data")
			}
			fid := target.Chunks[0].FileId
			switch change {
			case "blob bytes":
				f.store.mu.Lock()
				f.store.blobs[fid] = append([]byte("changed "), f.store.blobs[fid]...)
				f.store.mu.Unlock()
			case "chunk file id":
				data, err := f.store.Get(ctx, fid)
				if err != nil {
					t.Fatal(err)
				}
				other, err := f.store.Put(ctx, data) // the same bytes under another id
				if err != nil {
					t.Fatal(err)
				}
				target.Chunks[0].FileId = other
				if err := f.store.MemFiler.UpdateEntry(ctx, dir, target, nil); err != nil {
					t.Fatal(err)
				}
			}
			if after, _ := f.sides(t); after == before {
				t.Fatalf("a changed %s under %s/%s escaped the sweep's comparison", change, dir, target.Name)
			}
		})
	}
}
