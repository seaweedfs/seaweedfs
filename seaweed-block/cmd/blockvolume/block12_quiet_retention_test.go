package main

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/retain"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// quietRetention is a named volume LIVE under s1/r1 with three scheduled
// snapshots whose newest keeps 1 (two retirable), reopened QUIET (head =
// remote = the attach position) by a provider running the holder's real
// maintenance pass (retention, then the named clean) every interval. The
// log is captured for the pass's clean line.
type quietRetention struct {
	t      *testing.T
	ctx    context.Context
	cat    *chunkstore.BCatalog
	ref    chunkstore.VolumeRef
	b      *durable.DurableProvider
	logged *lockedLog
}

func newQuietRetention(t *testing.T, ctx context.Context, interval time.Duration) *quietRetention {
	t.Helper()
	cat, err := chunkstore.NewBCatalog(chunkstore.NewMemFiler(), &maintenanceBlobs{d: map[string][]byte{}}, "/quiet")
	if err != nil {
		t.Fatal(err)
	}
	res, err := cat.CreateNamed(ctx, "n1", layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096})
	if err != nil {
		t.Fatal(err)
	}
	q := &quietRetention{t: t, ctx: ctx, cat: cat, ref: res.Ref}
	root := t.TempDir()
	provider := func(tune func(*durable.ProviderConfig)) *durable.DurableProvider {
		t.Helper()
		cfg := durable.ProviderConfig{
			Impl: durable.ImplWALStoreChunk, StorageRoot: root, NumBlocks: 64, BlockSize: 4096, ChunkBlocks: 4, ChunkHolder: "s1/r1",
			ChunkEndpoint:      layout.Endpoint{Data: "127.0.0.1:3260", Control: "127.0.0.1:3261"},
			ChunkLayoutHeadFor: func(string) (layout.StartStore, error) { return cat.Store(q.ref) },
			ChunkLayoutRemoteFor: func(_ string, me layout.HolderID) (storage.ChunkRemote, error) {
				return chunkstore.NewLayoutRemote(cat, q.ref, me)
			},
		}
		if tune != nil {
			tune(&cfg)
		}
		p, err := durable.NewDurableProvider(cfg, stopTableView{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Close() })
		return p
	}
	a := provider(nil)
	q.open(a)
	q.write(a, 0, 0x5a)
	old := time.Now().Add(-2 * time.Hour).UnixNano()
	for i := 0; i < 3; i++ {
		meta := layout.SnapshotMeta{CreatedNs: old + int64(i), Class: layout.ClassScheduled, Labels: map[string]string{retain.LabelScheduleKeep: "1"}}
		if _, err := a.SnapshotVolume(ctx, "n1", fmt.Sprintf("s%02d", i), meta); err != nil {
			t.Fatalf("seed snapshot %d: %v", i, err)
		}
	}
	if verdict, _, err := a.StopCutVolume(ctx, "n1"); err != nil || verdict != durable.StopCutCovered {
		t.Fatalf("setup: the stop's final cut: verdict %d, %v", verdict, err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if n := len(q.record().Snapshots); n != 3 {
		t.Fatalf("setup: %d snapshots, want 3", n)
	}
	q.b = provider(func(cfg *durable.ProviderConfig) {
		cfg.ChunkMaintenanceInterval = interval
		cfg.ChunkMaintenance = newChunkMaintenance(cat, q.ref, func(context.Context) (layoutCleaner, error) { return nil, errNoLayoutHolder }, true, time.Now)
	})
	q.logged = &lockedLog{}
	log.SetOutput(q.logged)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	q.open(q.b)
	return q
}

func (q *quietRetention) open(p *durable.DurableProvider) {
	q.t.Helper()
	if _, err := p.EnsureStorage("n1"); err != nil {
		q.t.Fatal(err)
	}
	if err := p.OpenAt(q.ctx, "n1", layout.At{VolumeID: q.ref.ID, Gen: q.record().Gen}); err != nil {
		q.t.Fatalf("the opening: %v", err)
	}
}

func (q *quietRetention) write(p *durable.DurableProvider, off int64, fill byte) {
	q.t.Helper()
	if _, err := p.Backend("n1").Write(q.ctx, off, bytes.Repeat([]byte{fill}, 4096)); err != nil {
		q.t.Fatal(err)
	}
	if err := p.Backend("n1").Sync(q.ctx); err != nil {
		q.t.Fatal(err)
	}
}

func (q *quietRetention) record() layout.Head {
	q.t.Helper()
	h, _, err := q.cat.ReadHead(q.ctx, q.ref)
	if err != nil {
		q.t.Fatal(err)
	}
	return h
}

// rootFetch is the store's own answer for root's object, read cold (the
// named reader's path, through the store's Fetch): found, and the error.
func (q *quietRetention) rootFetch(root layout.RootName) (found bool, err error) {
	q.t.Helper()
	st, serr := q.cat.Store(q.ref)
	if serr != nil {
		q.t.Fatal(serr)
	}
	seen := false
	fetch := func(ctx context.Context, p string) ([]byte, bool, error) {
		b, ok, e := st.Fetch(ctx, p)
		if strings.HasSuffix(p, "/"+root.Path()) {
			seen, found, err = true, ok, e
		}
		return b, ok, e
	}
	rd, rerr := layout.NewNamedReader("/quiet/"+layout.NamedObjectsDir, q.ref.ID, fetch)
	if rerr != nil {
		q.t.Fatal(rerr)
	}
	_, _ = rd.Open(q.ctx, root)
	if !seen {
		q.t.Fatalf("the cold open of %s fetched no root object", root)
	}
	return found, err
}

// rootStored: the store holds root's object (found, no error).
func (q *quietRetention) rootStored(root layout.RootName) bool {
	q.t.Helper()
	found, err := q.rootFetch(root)
	return found && err == nil
}

// rootGone: the store answers NOT FOUND for root's object, with no error (not
// a corrupt object, not an I/O failure).
func (q *quietRetention) rootGone(root layout.RootName) bool {
	q.t.Helper()
	found, err := q.rootFetch(root)
	return !found && err == nil
}

// deleteOldest waits for the interval's FIRST pass (due within the named
// first-pass spread of the opening; the next is an interval away), so the
// pass that follows the delete is the kick's or the probe's alone. Then it
// runs the operator's snapshot delete as the control endpoint runs it
// (RunDeleteNamedSnapshotAt on the holder's store); kick also kicks the
// maintenance pass, as that endpoint does. It returns the deleted
// snapshot's root, now garbage, and the record after the delete.
func (q *quietRetention) deleteOldest(kick bool) (layout.RootName, layout.Head) {
	q.t.Helper()
	first, stop := context.WithTimeout(q.ctx, 60*time.Second)
	defer stop()
	if err := waits.Poll(first, "the interval's first pass", 50*time.Millisecond, func(context.Context) (bool, error) {
		return strings.Contains(q.logged.String(), "clean=named"), nil
	}); err != nil {
		q.t.Fatalf("the interval's first maintenance pass did not run: %v", err)
	}
	h := q.record()
	s00, ok := h.Snapshots["s00"]
	if !ok || !q.rootStored(s00.Root) {
		q.t.Fatalf("setup: s00 %t, its root stored %t", ok, ok && q.rootStored(s00.Root))
	}
	st, err := q.cat.HolderStore(q.ref)
	if err != nil {
		q.t.Fatal(err)
	}
	if _, err := layout.RunDeleteNamedSnapshotAt(q.ctx, st, "s00", s00.Gen); err != nil {
		q.t.Fatalf("the operator's delete of s00: %v", err)
	}
	if kick && !q.b.KickMaintenance("n1") {
		q.t.Fatal("the delete's maintenance kick was not accepted")
	}
	after := q.record()
	if len(after.Snapshots) != 2 {
		q.t.Fatalf("after the delete %d snapshots; want 2", len(after.Snapshots))
	}
	return s00.Root, after
}

// afterDelete waits for the pass the delete started to clean the deleted
// snapshot's root (the actual orphan gone), then requires that it retired
// nothing: the record still at the delete's generation with 2 snapshots.
func (q *quietRetention) afterDelete(root layout.RootName, after layout.Head, within time.Duration, what string) {
	q.t.Helper()
	cleaned, stop := context.WithTimeout(q.ctx, within)
	defer stop()
	if err := waits.Poll(cleaned, what+": the deleted snapshot's root cleaned", 50*time.Millisecond, func(context.Context) (bool, error) { return q.rootGone(root), nil }); err != nil {
		q.t.Fatalf("%s: the store does not answer NOT FOUND (no error) for the deleted snapshot's root; want the pass's clean to delete it (%v)", what, err)
	}
	if h := q.record(); h.Gen != after.Gen || len(h.Snapshots) != 2 {
		q.t.Fatalf("%s: the pass moved the record to generation %d with %d snapshot(s); want the delete's %d with 2: the delete is explicit, a further retirement is not", what, h.Gen, len(h.Snapshots), after.Gen)
	}
}

// ROW 9 of the quiet opening: retention is an automatic record write. On a
// quiet restart (head = remote = the attach position) the maintenance pass
// retires nothing, though the record holds retirable snapshots; after one
// guest write retirement resumes. The pass's CLEAN keeps running while
// quiet (it writes no record).
func TestBlock12QuietRestartRetiresNothingUntilAGuestWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	q := newQuietRetention(t, ctx, 100*time.Millisecond)
	if err := waits.Absent(ctx, "a retirement on a quiet restart", time.Second, func() bool { return len(q.record().Snapshots) != 3 }); err != nil {
		t.Fatalf("a quiet restart's maintenance retired %d snapshot(s) with no guest write; want none (retention is an automatic record write) (%v)", 3-len(q.record().Snapshots), err)
	}
	if !strings.Contains(q.logged.String(), "clean=named") {
		t.Fatalf("no named clean ran while quiet; want the clean to keep running (log: %q)", q.logged.String())
	}
	q.write(q.b, 4096, 0x6b)
	resumed, stop := context.WithTimeout(ctx, 10*time.Second)
	defer stop()
	if err := waits.Poll(resumed, "retirement after a guest write", 20*time.Millisecond, func(context.Context) (bool, error) { return len(q.record().Snapshots) == 1, nil }); err != nil {
		t.Fatalf("after a guest write retention left %d snapshots; want the keep label's 1 (%v)", len(q.record().Snapshots), err)
	}
}

// ROW 9 (b), the KICK: while quiet, the operator deletes the oldest of the
// three scheduled snapshots and its endpoint kicks the pass. The kicked pass
// cleans (the deleted snapshot's root is gone) and admits no retention: the
// other retirable snapshot stays. The interval's next pass is an hour away.
func TestBlock12QuietKickedPassRetiresNothing(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	q := newQuietRetention(t, ctx, time.Hour)
	root, after := q.deleteOldest(true)
	q.afterDelete(root, after, 10*time.Second, "the kicked pass")
}

// ROW 9 (c), the PROBE: the same delete with NO kick (as another process's
// delete would be): the pass the snapshot probe starts on the missing name
// cleans and admits no retention.
func TestBlock12QuietProbedPassRetiresNothing(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()
	q := newQuietRetention(t, ctx, time.Hour)
	root, after := q.deleteOldest(false)
	q.afterDelete(root, after, 60*time.Second, "the probed pass")
}

// lockedLog is a log sink read while the provider's workers write to it.
type lockedLog struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}
