package volume

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable/testutil"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// answeringDetachProvider answers every plain detach with its answer of that
// moment and counts the calls.
type answeringDetachProvider struct {
	handleCutProvider
	mu     sync.Mutex
	lsn    uint64
	err    error
	called int
}

func (p *answeringDetachProvider) answer(lsn uint64, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.lsn, p.err = lsn, err
}

func (p *answeringDetachProvider) asked() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.called
}

func (p *answeringDetachProvider) DetachVolumePlain(context.Context, string) (storage.ChunkCutResult, uint64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.called++
	if p.err != nil {
		return storage.ChunkCutResult{}, 0, p.err
	}
	return storage.ChunkCutResult{H: p.lsn, Head: storage.ChunkHead{Gen: p.lsn + 100}}, p.lsn, nil
}

// endedPlainDetach starts a plain detach and waits for its end.
func endedPlainDetach(t *testing.T, c *chunkControl, which string, window time.Duration) *manualCutHandle {
	t.Helper()
	h, err := c.startPlainDetach("v1", window, time.Time{})
	if err != nil {
		t.Fatalf("%s: refused: %v; want admitted, no detach is running", which, err)
	}
	<-h.done
	return h
}

// advanceTo moves the clock of the test's bubble to at.
func advanceTo(t *testing.T, at time.Time) {
	t.Helper()
	if err := waits.Poll(context.Background(), "the bubble's clock", time.Until(at), func(context.Context) (bool, error) {
		return !time.Now().Before(at), nil
	}); err != nil {
		t.Fatal(err)
	}
}

// cutStatus is the status route's answer for id.
func cutStatus(t *testing.T, s *StatusServer, id string) (int, ChunkDetachResponse, chunkErrorBody) {
	t.Helper()
	w := serve(t, s, http.MethodGet, "/chunk/cut?volumeID=v1&cutID="+id, "", "")
	var ok ChunkDetachResponse
	var failed chunkErrorBody
	var err error
	if w.Code == http.StatusOK {
		err = json.Unmarshal(w.Body.Bytes(), &ok)
	} else {
		err = json.Unmarshal(w.Body.Bytes(), &failed)
	}
	if err != nil {
		t.Fatalf("status of %s: %d %s: %v", id, w.Code, w.Body, err)
	}
	return w.Code, ok, failed
}

// A plain detach asked right after one that ended with success is admitted
// at once and asks the provider again: its answer is what the provider says
// then, not the first one's answer.
func TestASecondPlainDetachAfterASuccessAsksTheProviderAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := &answeringDetachProvider{}
		c := NewChunkControl(p, nil, chunkstore.VolumeRef{}).(*chunkControl)
		defer c.closeSnapshotOperations(context.Background())
		p.answer(21, nil)
		first := endedPlainDetach(t, c, "the first detach", 2*time.Minute)
		if first.err != nil || first.detach.CutLSN != 21 || p.asked() != 1 {
			t.Fatalf("setup: the first detach: %+v %v after %d call(s)", first.detach, first.err, p.asked())
		}
		p.answer(34, nil)
		second := endedPlainDetach(t, c, "a second detach after a successful one", 2*time.Minute)
		if p.asked() != 2 {
			t.Fatalf("the provider was asked %d time(s), want again for the second detach", p.asked())
		}
		if second.err != nil || second.detach.CutLSN != 34 || second.detach.HeadGen != 134 {
			t.Fatalf("the second detach: %+v %v, want the provider's second answer (LSN 34, generation 134)", second.detach, second.err)
		}
	})
}

// The same after each end that is not a success: the retry the caller is
// told to make is admitted at once.
func TestASecondPlainDetachAfterAFailedOneIsAdmittedAtOnce(t *testing.T) {
	for _, c := range []struct {
		code string
		err  error
	}{
		{"plain_detach_busy", durable.ErrPlainDetachBusy},
		{codeDetachAborted, durable.ErrDetachAborted},
		{chunkstore.CodeOutcomeUnknown, durable.ErrDetachOutcomeUnknown},
	} {
		t.Run(c.code, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := &answeringDetachProvider{}
				ctl := NewChunkControl(p, nil, chunkstore.VolumeRef{}).(*chunkControl)
				defer ctl.closeSnapshotOperations(context.Background())
				p.answer(0, c.err)
				first := endedPlainDetach(t, ctl, "the first detach", 2*time.Minute)
				if _, code, _ := chunkErrorCode(first.err); code != c.code {
					t.Fatalf("setup: the first detach ended %v (code %q), want %s", first.err, code, c.code)
				}
				p.answer(34, nil)
				before := p.asked()
				second := endedPlainDetach(t, ctl, "a second detach after "+c.code, 2*time.Minute)
				if second.err != nil || second.detach.CutLSN != 34 || p.asked() != before+1 {
					t.Fatalf("the second detach: %+v %v after %d more call(s), want the provider's answer of now", second.detach, second.err, p.asked()-before)
				}
			})
		})
	}
}

// While a plain detach runs, a second one is refused, and the refusal names
// the running one, so its caller can follow that id.
func TestASecondPlainDetachNamesTheRunningOne(t *testing.T) {
	p := newDetachHandleProvider()
	c := detachControl(p)
	defer c.closeSnapshotOperations(context.Background())
	s := chunkServer(t, c, true)
	first, err := c.startPlainDetach("v1", time.Minute, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	w := serve(t, s, http.MethodPost, "/chunk/detach", `{"volumeID":"v1","plain":true,"timeoutMs":60000}`, "")
	var body chunkErrorBody
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || w.Code != http.StatusConflict || body.Code != "cut_busy" || body.Reason != "detach_in_progress" || !body.Retryable {
		t.Fatalf("a second detach while one runs: %d %s %v, want 409 cut_busy detach_in_progress, retryable", w.Code, w.Body, err)
	}
	if body.CutID != first.id {
		t.Fatalf("the refusal names %q, want the running detach %q", body.CutID, first.id)
	}
	close(p.gate)
	close(p.release)
	<-first.done
	if first.err != nil || first.detach.CutLSN != 21 {
		t.Fatalf("the running detach after the refused one: %+v %v, want completed", first.detach, first.err)
	}
}

// Admitting a second plain detach takes nothing from the first one's
// client: the first id answers the first result until the first handle's own
// time is over, and only then is it forgotten.
func TestTheFirstPlainDetachsAnswerOutlivesASecondDetach(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := &answeringDetachProvider{}
		c := NewChunkControl(p, nil, chunkstore.VolumeRef{}).(*chunkControl)
		defer c.closeSnapshotOperations(context.Background())
		s := chunkServer(t, c, true)
		const window = 2 * time.Minute
		p.answer(21, nil)
		first := endedPlainDetach(t, c, "the first detach", window)
		over := time.Now().Add(window + manualCutObservationSlack)
		p.answer(34, nil)
		second := endedPlainDetach(t, c, "a second detach while the first answer is kept", 2*window)
		firstAnswers := func(when string) {
			t.Helper()
			if code, got, failed := cutStatus(t, s, first.id); code != http.StatusOK || got.CutLSN != 21 {
				t.Fatalf("the first detach's id %s: %d %+v %+v, want its own result (LSN 21)", when, code, got, failed)
			}
		}
		firstAnswers("right after the second detach")
		advanceTo(t, over.Add(-time.Nanosecond))
		firstAnswers("at the end of its own time")
		advanceTo(t, over)
		if code, got, failed := cutStatus(t, s, first.id); code != http.StatusNotFound || failed.Code != "unknown_cut_id" {
			t.Fatalf("the first detach's id after its own time: %d %+v %+v, want unknown_cut_id", code, got, failed)
		}
		if code, got, failed := cutStatus(t, s, second.id); code != http.StatusOK || got.CutLSN != 34 {
			t.Fatalf("the second detach's id: %d %+v %+v, want its own result (LSN 34)", code, got, failed)
		}
	})
}

// The kept answers are bounded: with 64 kept detach handles the next plain
// detach is refused with handles_full, asks the provider nothing, and is
// admitted as soon as one has aged out.
func TestKeptPlainDetachAnswersAreBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const kept = 64
		p := &answeringDetachProvider{}
		c := NewChunkControl(p, nil, chunkstore.VolumeRef{}).(*chunkControl)
		defer c.closeSnapshotOperations(context.Background())
		p.answer(21, nil)
		const window = 2 * time.Minute
		start := time.Now()
		for i := 0; i < kept; i++ {
			if h, err := c.startPlainDetach("v1", window, time.Time{}); err != nil {
				t.Fatalf("detach %d of %d, each after the one before ended: refused: %v; want admitted", i+1, kept, err)
			} else {
				<-h.done
			}
			advanceTo(t, start.Add(time.Duration(i+1)*time.Second))
		}
		full := func(when string) {
			t.Helper()
			before := p.asked()
			_, err := c.startPlainDetach("v1", window, time.Time{})
			var busy *storage.CutBusyError
			if !errors.As(err, &busy) || busy.Reason != "handles_full" || p.asked() != before {
				t.Fatalf("a detach over %d kept ones, %s: %v after %d provider call(s), want cut_busy handles_full and none", kept, when, err, p.asked()-before)
			}
		}
		full("at once")
		over := start.Add(window + manualCutObservationSlack)
		advanceTo(t, over.Add(-time.Nanosecond))
		full("just before the oldest ages out")
		advanceTo(t, over)
		if h, err := c.startPlainDetach("v1", window, time.Time{}); err != nil {
			t.Fatalf("a detach after the oldest kept one aged out: %v, want admitted", err)
		} else {
			<-h.done
		}
		full("with the freed place taken")
	})
}

// heldStopRemote is the store seen by one holder whose next detaching commit
// gets no answer (applied tells whether the store applied it) and whose
// read-back and stop settlement get none while held. detached counts the detaching commits the
// store applied.
type heldStopRemote struct {
	*chunkstore.LayoutRemote
	applied   bool
	open      chan struct{} // closed: the store answers again
	lost      atomic.Bool   // a detaching commit got no answer
	settles   atomic.Int32  // settlement calls that reached the held store
	detached  atomic.Int32
	headReads atomic.Int32
	sent      waits.Event // the store has seen the commit that gets no answer
}

func (r *heldStopRemote) held() bool {
	select {
	case <-r.open:
		return false
	default:
		return true
	}
}

func (r *heldStopRemote) commit(next storage.ChunkHead, do func() (uint64, error)) (uint64, error) {
	if next.State != storage.ChunkHeadDetached {
		return do()
	}
	if r.held() {
		r.lost.Store(true)
		defer r.sent.Mark()
	}
	if r.held() && !r.applied {
		return 0, errors.New("fixture: the detaching commit got no answer")
	}
	gen, err := do()
	if err == nil {
		r.detached.Add(1)
		if r.held() {
			return 0, errors.New("fixture: the detaching commit's answer was lost")
		}
	}
	return gen, err
}

func (r *heldStopRemote) CASHead(ctx context.Context, expected storage.ChunkHeadVersion, next storage.ChunkHead) (uint64, error) {
	return r.commit(next, func() (uint64, error) { return r.LayoutRemote.CASHead(ctx, expected, next) })
}

func (r *heldStopRemote) CASHeadDelta(ctx context.Context, expected storage.ChunkHeadVersion, next storage.ChunkHead, changes map[uint64]*storage.ChunkRef) (uint64, error) {
	return r.commit(next, func() (uint64, error) { return r.LayoutRemote.CASHeadDelta(ctx, expected, next, changes) })
}

func (r *heldStopRemote) GetHead(ctx context.Context) (storage.ChunkHead, error) {
	if r.held() && r.lost.Load() {
		return storage.ChunkHead{}, errors.New("fixture: the record cannot be read back")
	}
	return r.LayoutRemote.GetHead(ctx)
}

func (r *heldStopRemote) GetHeadRoot(ctx context.Context) (storage.ChunkHead, error) {
	if r.held() && r.lost.Load() {
		return storage.ChunkHead{}, errors.New("fixture: the record cannot be read back")
	}
	return r.LayoutRemote.GetHeadRoot(ctx)
}

func (r *heldStopRemote) AbortOpenSession(ctx context.Context) (string, error) {
	if r.held() {
		r.settles.Add(1)
	}
	select {
	case <-r.open:
		return r.LayoutRemote.AbortOpenSession(ctx)
	case <-ctx.Done():
		return "", ctx.Err()
	case <-time.After(20 * time.Millisecond):
		return "", errors.New("fixture: the settlement got no answer")
	}
}

func (r *heldStopRemote) ReadHead(ctx context.Context) (layout.Head, error) {
	r.headReads.Add(1)
	return r.LayoutRemote.ReadHead(ctx)
}

// countedPlainDetaches is the real provider with its answered plain
// detaches counted.
type countedPlainDetaches struct {
	*durable.DurableProvider
	answered atomic.Int32
}

func (p *countedPlainDetaches) DetachVolumePlain(ctx context.Context, volumeID string) (storage.ChunkCutResult, uint64, error) {
	defer p.answered.Add(1)
	return p.DurableProvider.DetachVolumePlain(ctx, volumeID)
}

// Through the real provider: a plain detach asked at once after one that
// ended outcome_unknown meets that stop's settlement still running. While
// the store holds the settlement, the second detach writes no record and
// reports no seal. When the store answers, there is one outcome: a commit
// that had been applied is not made again, one that had not is made once,
// and the second detach answers with the record's generation, read anew.
func TestASecondPlainDetachDuringTheFirstOnesSettlement(t *testing.T) {
	for _, c := range []struct {
		name    string
		applied bool
	}{{"the lost commit was applied", true}, {"the lost commit was not applied", false}} {
		t.Run(c.name, func(t *testing.T) {
			ctx := context.Background()
			fixture := testutil.NewLayoutFixture(t, "v1", 256, 16)
			cfg := durable.ProviderConfig{Impl: durable.ImplWALStoreChunk, StorageRoot: t.TempDir(), BlockSize: 4096, NumBlocks: 256, ChunkBlocks: 16}
			fixture.Configure(&cfg)
			remote := &heldStopRemote{applied: c.applied, open: make(chan struct{})}
			answerAgain := sync.OnceFunc(func() { close(remote.open) })
			cfg.ChunkLayoutRemoteFor = func(_ string, me layout.HolderID) (storage.ChunkRemote, error) {
				r, err := chunkstore.NewLayoutRemote(fixture.Catalog, fixture.Ref, me)
				remote.LayoutRemote = r
				return remote, err
			}
			dp, err := durable.NewDurableProvider(cfg, healthyView{})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { answerAgain(); _ = dp.Close() })
			st, err := dp.EnsureStorage("v1")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := dp.RecoverVolume(ctx, "v1"); err != nil {
				t.Fatal(err)
			}
			data := bytes.Repeat([]byte{'D'}, 4096)
			if _, err := st.Write(0, data); err != nil {
				t.Fatal(err)
			}
			if _, err := st.Sync(); err != nil {
				t.Fatal(err)
			}
			record := func() layout.Head {
				t.Helper()
				h, found, err := fixture.Catalog.ReadHead(ctx, fixture.Ref)
				if err != nil || !found {
					t.Fatalf("HEAD: found=%v err=%v", found, err)
				}
				return h
			}
			provider := &countedPlainDetaches{DurableProvider: dp}
			ctl := NewChunkControl(provider, fixture.Catalog, fixture.Ref).(*chunkControl)
			defer ctl.closeSnapshotOperations(ctx)
			defer answerAgain()

			// The first detach's time ends once the store has seen its commit,
			// however slow this machine is.
			ctl.opMu.Lock()
			root := ctl.opCtx
			firstCtx, endFirst := context.WithCancel(root)
			ctl.opCtx = firstCtx
			ctl.opMu.Unlock()
			defer endFirst()
			go func() {
				select {
				case <-remote.sent.Done():
				case <-firstCtx.Done():
				}
				endFirst()
			}()
			first := endedPlainDetach(t, ctl, "the first detach", time.Minute)
			ctl.opMu.Lock()
			ctl.opCtx = root
			ctl.opMu.Unlock()
			if _, code, _ := chunkErrorCode(first.err); code != chunkstore.CodeOutcomeUnknown {
				t.Fatalf("setup: the first detach ended %v (code %q), want %s", first.err, code, chunkstore.CodeOutcomeUnknown)
			}
			before := record()
			if (before.State == layout.StateDetached) != c.applied {
				t.Fatalf("setup: the record after the lost commit is %s, applied=%v", before.State, c.applied)
			}

			settles, answered := remote.settles.Load(), provider.answered.Load()
			second, err := ctl.startPlainDetach("v1", time.Minute, time.Time{})
			if err != nil {
				t.Fatalf("a second detach while the first one's settlement runs in the background: refused: %v; want admitted, the first has ended", err)
			}
			waitUntil(t, "the held settlement and the second detach's calls to the provider overlap", func() bool {
				return remote.settles.Load() >= settles+2 && provider.answered.Load() >= answered+3
			})
			select {
			case <-second.done:
				t.Fatalf("the second detach ended while the settlement was held: %+v %v", second.detach, second.err)
			default:
			}
			if got := record(); got.Gen != before.Gen || got.State != before.State || got.Activity.Kind != before.Activity.Kind {
				t.Fatalf("the record was written while the settlement was held: generation %d %s %s -> %d %s %s", before.Gen, before.State, before.Activity.Kind, got.Gen, got.State, got.Activity.Kind)
			}

			reads := remote.headReads.Load()
			answerAgain()
			select {
			case <-second.done:
			case <-time.After(20 * time.Second):
				t.Fatal("the second detach did not end after the store answered again")
			}
			after := record()
			if second.err != nil || after.State != layout.StateDetached || second.detach.HeadGen != after.Gen || second.detach.CutLSN != after.Position {
				t.Fatalf("the second detach: %+v %v; the record: %s generation %d position %d; want one sealed outcome and its generation", second.detach, second.err, after.State, after.Gen, after.Position)
			}
			if c.applied && after.Gen != before.Gen {
				t.Fatalf("a record sealed at generation %d was written again: %d", before.Gen, after.Gen)
			}
			if n := remote.detached.Load(); n != 1 {
				t.Fatalf("%d detaching commits were applied, want one", n)
			}
			// One read is the first stop's settlement, the next the second detach's own.
			if n := remote.headReads.Load() - reads; n < 2 {
				t.Fatalf("%d record read(s) after the store answered again, want the settlement's and the second detach's own", n)
			}
			if got := committedBlock(t, fixture, after, 0); !bytes.Equal(got, data) {
				t.Fatal("the sealed image lacks the synced write")
			}
			w := httptest.NewRecorder()
			ctl.writeManualCut(w, first)
			var body chunkErrorBody
			if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || body.Code != chunkstore.CodeOutcomeUnknown {
				t.Fatalf("the first detach's own answer afterwards: %d %s %v, want %s", w.Code, w.Body, err, chunkstore.CodeOutcomeUnknown)
			}
		})
	}
}
