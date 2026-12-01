package durable_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/hostlimit"
)

// admitRecorder is the provider's cut budget: the real limiter, with
// every Admit call's time and outcome recorded.
type admitRecorder struct {
	*hostlimit.Limiter
	mu     sync.Mutex
	events []admitEvent
}

type admitEvent struct {
	at   time.Time
	held bool // refused because every slot was held
	ok   bool
}

func (r *admitRecorder) Admit(ctx context.Context, payload int64, abort func(error)) (uint64, error) {
	id, err := r.Limiter.Admit(ctx, payload, abort)
	r.mu.Lock()
	r.events = append(r.events, admitEvent{at: time.Now(), held: errors.Is(err, hostlimit.ErrSlotsHeld), ok: err == nil})
	r.mu.Unlock()
	return id, err
}

func (r *admitRecorder) snapshot() []admitEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]admitEvent(nil), r.events...)
}

// slotWaitProvider opens v1 with a 100 ms cut timer under a host limiter
// whose only normal slot another process holds; release frees it. baseGen
// is HEAD's generation once the volume is open (opening may publish one
// itself, without a cut).
func slotWaitProvider(t *testing.T) (p *durable.DurableProvider, lim *admitRecorder, c *layoutCase, release func(), baseGen uint64) {
	t.Helper()
	limitCfg := hostlimit.DefaultConfig(t.TempDir())
	limitCfg.NormalSlots, limitCfg.UrgentSlots = 1, 1
	holder, err := hostlimit.New(limitCfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(holder.Close)
	ticket, err := holder.Admit(context.Background(), 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	held := true
	release = func() {
		if held {
			held = false
			holder.Release(ticket)
		}
	}
	t.Cleanup(release)
	inner, err := hostlimit.New(limitCfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(inner.Close)
	lim = &admitRecorder{Limiter: inner}
	c = newLayoutCase(t, pcBlocks, pcChunkBlocks)
	p = c.provider(t, t.TempDir(), v1View(), "s/r1", func(cfg *durable.ProviderConfig) {
		cfg.ChunkBudget = lim
		cfg.ChunkCaptureInterval = 100 * time.Millisecond
	})
	s := openRecovered(t, p)
	if _, err = s.Write(0, block(0x5c)); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Sync(); err != nil {
		t.Fatal(err)
	}
	return p, lim, c, release, c.head(t).Gen
}

// admitted reports whether any recorded Admit call succeeded.
func admitted(events []admitEvent) bool {
	for _, e := range events {
		if e.ok {
			return true
		}
	}
	return false
}

// refusedAt returns the times of the recorded held-slot refusals.
func refusedAt(events []admitEvent) []time.Time {
	var at []time.Time
	for _, e := range events {
		if e.held {
			at = append(at, e.at)
		}
	}
	return at
}

// A timer cut refused because every host slot is held keeps being retried by
// the slot wait's poll, not by the failure backoff (1 s, 2 s, 4 s, ...); once
// the slot frees, the next attempt is admitted. Times are the limiter's own
// Admit calls. The test waits for events, with bounds wide enough for a
// loaded runner yet far below what the backoff would take: eight refusals
// within the outer budget, no gap above slotGapLimit (the backoff's eighth
// gap would be 64 s), and the admission within slotGapLimit of the release.
const slotGapLimit = 3 * time.Second

func TestTimerCutRunsSoonAfterHostSlotFrees(t *testing.T) {
	p, lim, c, release, baseGen := slotWaitProvider(t)
	var refusals []time.Time
	budget := eventBudget(t)
	for deadline := time.Now().Add(budget); ; time.Sleep(10 * time.Millisecond) {
		if refusals = refusedAt(lim.snapshot()); len(refusals) >= 8 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d refused admissions in %s; a slot wait retries by its poll, not by the failure backoff", len(refusals), budget)
		}
	}
	for i := 1; i < len(refusals); i++ {
		if gap := refusals[i].Sub(refusals[i-1]); gap > slotGapLimit {
			t.Fatalf("admission %d came %s after the previous refusal (the failure backoff, not the slot poll)", i, gap)
		}
	}
	if admitted(lim.snapshot()) {
		t.Fatal("a cut was admitted while the only slot was held")
	}
	if h := c.head(t); h.Gen != baseGen {
		t.Fatalf("HEAD moved from generation %d to %d while the only slot was held", baseGen, h.Gen)
	}
	if cs := chunkStatus(t, p).CutSchedule; cs == nil || cs.HostSlotWaits == 0 || cs.HostSlotWaitSinceNs == 0 || cs.TicketDueHostNs == 0 {
		t.Fatalf("waiting for a host slot (with its ticket) is not reported: %+v", cs)
	}

	before := len(lim.snapshot())
	freed := time.Now()
	release()
	var admittedAt time.Time
	budget = eventBudget(t)
	for deadline := time.Now().Add(budget); admittedAt.IsZero(); time.Sleep(10 * time.Millisecond) {
		for _, e := range lim.snapshot()[before:] {
			if e.ok {
				admittedAt = e.at
				break
			}
		}
		if admittedAt.IsZero() && time.Now().After(deadline) {
			t.Fatalf("no cut admitted within %s of the slot freeing", budget)
		}
	}
	if d := admittedAt.Sub(freed); d > slotGapLimit {
		t.Fatalf("the first admission came %s after the slot freed; want the next poll, <= %s", d, slotGapLimit)
	}
	budget = eventBudget(t)
	for deadline := time.Now().Add(budget); ; time.Sleep(10 * time.Millisecond) {
		if h := c.head(t); h.Gen > baseGen {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the admitted cut did not publish within %s", budget)
		}
	}
	budget = eventBudget(t)
	for deadline := time.Now().Add(budget); ; time.Sleep(10 * time.Millisecond) {
		if cs := chunkStatus(t, p).CutSchedule; cs != nil && cs.HostSlotWaitSinceNs == 0 && cs.TicketDueHostNs == 0 && cs.HostSlotWaits >= uint64(len(refusals)) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the wait is still reported after a successful cut: %+v", chunkStatus(t, p).CutSchedule)
		}
	}
}

// A plain detach stops the timer before its seal; the seal (urgent, so it
// takes the urgent slot) succeeds, and status no longer reports a wait.
func TestSlotWaitEndsWithASuccessfulDetachSeal(t *testing.T) {
	p, lim, c, _, baseGen := slotWaitProvider(t)
	time.Sleep(600 * time.Millisecond)
	if len(refusedAt(lim.snapshot())) == 0 {
		t.Fatal("no refused timer cut while the slot was held")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, _, err := p.DetachVolumePlain(ctx, "v1"); err != nil {
		t.Fatalf("plain detach: %v", err)
	}
	if h := c.head(t); h.Gen <= baseGen {
		t.Fatalf("the seal did not publish: HEAD generation %d, %d at open", h.Gen, baseGen)
	}
	cs := chunkStatus(t, p).CutSchedule
	if cs == nil || cs.HostSlotWaitSinceNs != 0 || cs.HostSlotWaits == 0 {
		t.Fatalf("after a successful seal: %+v; want the count kept and no current wait", cs)
	}
}

func chunkStatus(t *testing.T, p *durable.DurableProvider) durable.ChunkStatus {
	t.Helper()
	for _, st := range p.DurableStatuses() {
		if st.VolumeID == "v1" && st.Chunk != nil {
			return *st.Chunk
		}
	}
	t.Fatal("no chunk status for v1")
	return durable.ChunkStatus{}
}
