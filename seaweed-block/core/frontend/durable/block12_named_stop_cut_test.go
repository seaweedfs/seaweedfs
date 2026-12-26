package durable

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// stopCutFiler is the in-memory filer with two faults for a record write:
// loseAnswer applies the Nth record update from now and loses its answer;
// readsFail then makes every read of the record fail (so the writer cannot
// settle what happened). It counts record updates. Its fields are read by the
// store's own goroutines (its background settler) while the test sets them:
// every access holds mu.
type stopCutFiler struct {
	*chunkstore.MemFiler
	mu         sync.Mutex
	updates    int
	loseAnswer int // 1-based from arming; 0: off
	readsFail  bool
}

// set changes the faults under mu.
func (f *stopCutFiler) set(change func(f *stopCutFiler)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change(f)
}

// recordUpdates is the count of record updates so far.
func (f *stopCutFiler) recordUpdates() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.updates
}

func (f *stopCutFiler) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	f.mu.Lock()
	fail := f.readsFail
	f.mu.Unlock()
	if fail && isRecordEntry(dir, name) {
		return nil, errors.New("connection reset: the store does not answer the read")
	}
	return f.MemFiler.LookupEntry(ctx, dir, name)
}

func (f *stopCutFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	if !isRecordEntry(dir, e.GetName()) {
		return f.MemFiler.UpdateEntry(ctx, dir, e, expected)
	}
	err := f.MemFiler.UpdateEntry(ctx, dir, e, expected)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.updates++
	if f.loseAnswer > 0 {
		if f.loseAnswer--; f.loseAnswer == 0 && err == nil {
			f.readsFail = true
			return errors.New("connection reset: the write landed, its answer is lost")
		}
	}
	return err
}

func stopCutHolder(t *testing.T, ctx context.Context) (*stopCutFiler, *chunkstore.BCatalog, chunkstore.VolumeRef, *DurableProvider) {
	t.Helper()
	f := &stopCutFiler{MemFiler: chunkstore.NewMemFiler()}
	b := &kzLayoutBlobs{b: map[string][]byte{}}
	cat, err := chunkstore.NewBCatalog(f, b, "/open-at")
	if err != nil {
		t.Fatal(err)
	}
	res, err := cat.CreateNamed(ctx, "v1", layout.Geometry{SizeBytes: 256 * 4096, BlockSize: 4096, ChunkBytes: 16 * 4096})
	if err != nil {
		t.Fatal(err)
	}
	p := openAtProvider(t, t.TempDir(), cat, res.Ref, "srv-a", noMaster)
	if _, err := p.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	if err := p.OpenAt(ctx, "v1", layout.At{VolumeID: res.Ref.ID, Gen: res.Gen}); err != nil {
		t.Fatalf("the claim: %v", err)
	}
	return f, cat, res.Ref, p
}

func stopCutWrite(t *testing.T, ctx context.Context, p *DurableProvider, offset int64, fill byte) []byte {
	t.Helper()
	data := bytes.Repeat([]byte{fill}, 4096)
	if _, err := p.Backend("v1").Write(ctx, offset, data); err != nil {
		t.Fatal(err)
	}
	if err := p.Backend("v1").Sync(ctx); err != nil { // the acknowledgement
		t.Fatal(err)
	}
	return data
}

// coldBlock0 reads block 0 of the record's CURRENT image from the store
// alone (nothing of the holder's).
func coldBlock0(t *testing.T, ctx context.Context, cat *chunkstore.BCatalog, ref chunkstore.VolumeRef, h layout.Head) []byte {
	t.Helper()
	st, err := cat.Store(ref)
	if err != nil {
		t.Fatal(err)
	}
	rd, err := layout.NewNamedReader("/open-at/"+layout.NamedObjectsDir, ref.ID, st.Fetch)
	if err != nil {
		t.Fatal(err)
	}
	var out []byte
	var readErr error
	if err := rd.EachRef(ctx, *h.Current, layout.AllShards, func(i uint64, r layout.Ref) bool {
		if i != 0 {
			return true
		}
		c, e := rd.ReadRef(ctx, r)
		if e != nil {
			readErr = e
			return false
		}
		out = c[:4096]
		return false
	}); err != nil || readErr != nil {
		t.Fatalf("the cold read of the current image: %v %v", err, readErr)
	}
	return out
}

// THE GRACEFUL STOP's FINAL CUT, with no master. It is the
// ordinary cut, not a detach: the record stays LIVE and names this holder.
// Its verdict is COVERAGE of the acknowledged writes: (a) the stop's own cut
// commits them: a cold read of the record's current image holds the block;
// (b) they were already covered: the stop commits NO NEW IMAGE and still
// says covered (its cut's session may open and roll back: two record writes
// that this holder's store accepted, and no commit).
func TestBlock12StopCutCoversTheAcknowledgedWriteAndKeepsTheRecordLive(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	_, cat, ref, p := stopCutHolder(t, ctx)
	data := stopCutWrite(t, ctx, p, 0, 0x5a)
	before, _, err := cat.ReadHead(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	verdict, _, err := p.StopCutVolume(ctx, "v1")
	if err != nil || verdict != StopCutCovered {
		t.Fatalf("the stop's final cut after an acknowledged write: verdict %d, %v; want covered", verdict, err)
	}
	h, _, err := cat.ReadHead(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	if h.State != layout.StateLive || h.Holder != before.Holder || h.Epoch != before.Epoch || h.ClaimID != before.ClaimID {
		t.Fatalf("the record after the stop's cut: state %s holder %q epoch %d; want LIVE and still this holder's (%q, epoch %d): a stop is not a detach", h.State, h.Holder, h.Epoch, before.Holder, before.Epoch)
	}
	if h.Position <= before.Position || h.Current == nil || !bytes.Equal(coldBlock0(t, ctx, cat, ref, h), data) {
		t.Fatalf("the record's current image after the stop's cut (position %d, was %d) does not hold the acknowledged block", h.Position, before.Position)
	}
	// (b) already covered: no new image.
	verdict, _, err = p.StopCutVolume(ctx, "v1")
	again, _, rerr := cat.ReadHead(ctx, ref)
	if err != nil || rerr != nil || verdict != StopCutCovered || again.Current == nil || *again.Current != *h.Current || again.Position != h.Position || again.State != layout.StateLive {
		t.Fatalf("a second stop cut with nothing new: verdict %d, %v; the record's image moved %t (position %d, was %d); want covered with NO new image", verdict, err, again.Current == nil || *again.Current != *h.Current, again.Position, h.Position)
	}
}

// THE VERDICT WHEN THE STOP's CUT DOES NOT COMMIT. It says one of
// two things, never "aborted" by guess:
//   - NOT COMMITTED, PROVED: the final commit was never issued (here: the
//     stop's time is already over): zero record writes;
//   - UNFINISHED, OUTCOME UNKNOWN: the commit was issued, it LANDED, its
//     answer was lost and the record could not be read: the verdict is not
//     "not committed" although this process saw no success.
func TestBlock12StopCutSaysProvedOrUnknownNeverAGuess(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	t.Run("never issued", func(t *testing.T) {
		f, cat, ref, p := stopCutHolder(t, ctx)
		stopCutWrite(t, ctx, p, 0, 0x11)
		before, _, _ := cat.ReadHead(ctx, ref)
		over, done := context.WithCancel(ctx)
		done() // the stop's limit has passed before the cut starts
		updates := f.recordUpdates()
		verdict, _, err := p.StopCutVolume(over, "v1")
		after, _, _ := cat.ReadHead(ctx, ref)
		if err == nil || verdict != StopCutNotCommitted || f.recordUpdates() != updates || after.Gen != before.Gen {
			t.Fatalf("verdict %d, %v, %d record writes, generation %d (was %d); want NOT COMMITTED with zero record writes", verdict, err, f.recordUpdates()-updates, after.Gen, before.Gen)
		}
	})
	t.Run("issued, landed, the answer lost", func(t *testing.T) {
		f, cat, ref, p := stopCutHolder(t, ctx)
		data := stopCutWrite(t, ctx, p, 0, 0x22)
		before, _, _ := cat.ReadHead(ctx, ref)
		f.set(func(f *stopCutFiler) { f.loseAnswer = 2 }) // a cut is two record writes: the session's begin, then the commit
		limit, done := context.WithTimeout(ctx, 5*time.Second)
		defer done()
		verdict, _, err := p.StopCutVolume(limit, "v1")
		if err == nil || verdict != StopCutOutcomeUnknown {
			t.Fatalf("verdict %d, %v; want UNFINISHED, OUTCOME UNKNOWN (the commit was issued and its answer lost)", verdict, err)
		}
		f.set(func(f *stopCutFiler) { f.readsFail = false })
		after, _, rerr := cat.ReadHead(ctx, ref)
		if rerr != nil || after.Position <= before.Position || !bytes.Equal(coldBlock0(t, ctx, cat, ref, after), data) {
			t.Fatalf("the commit whose answer was lost did not land (position %d, was %d; %v): this test's fault no longer makes the case", after.Position, before.Position, rerr)
		}
	})
}
