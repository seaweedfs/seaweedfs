package master

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// idleRig is a format level 1 cluster built through the production RPC path:
// three nodes, each volume RF1 with a workspace binding, placed, reported and
// assigned. Once every line is minted, nothing changes.
type idleRig struct {
	h      *Host
	conn   *grpc.ClientConn
	vols   []string
	server map[string]string
	slots  map[string][]*control.HeartbeatSlot
}

func newIdleRig(t *testing.T, volumes int, window time.Duration) *idleRig {
	t.Helper()
	h, err := New(Config{Freshness: authority.FreshnessConfig{FreshnessWindow: window}, Listen: "127.0.0.1:0", AuthorityStoreDir: t.TempDir(), LifecycleStoreDir: t.TempDir(), WorkspaceRPC: true, LifecycleProductLoop: true, LayoutCreateVolume: testLayoutCreateVolume, WorkspaceHeadReader: func(context.Context, string) (authority.WorkspaceHead, error) { return authority.WorkspaceHead{}, nil }})
	if err != nil {
		t.Fatal(err)
	}
	h.Start()
	t.Cleanup(func() { closeTestMaster(t, h) })
	conn, err := grpc.NewClient(h.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	r := &idleRig{h: h, conn: conn, server: map[string]string{}, slots: map[string][]*control.HeartbeatSlot{}}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	nodes := []string{"node-0", "node-1", "node-2"}
	for i, n := range nodes {
		if _, err := h.Lifecycle().Nodes.RegisterNode(lifecycle.NodeRegistration{ServerID: n, DataAddr: fmt.Sprintf("127.0.0.1:%d", 9200+i), CtrlAddr: fmt.Sprintf("127.0.0.1:%d", 9100+i)}); err != nil {
			t.Fatal(err)
		}
		r.heartbeat(t, ctx, n)
	}
	ws := control.NewWorkspaceServiceClient(conn)
	for i := 0; i < volumes; i++ {
		vol := fmt.Sprintf("v%03d", i)
		node := nodes[i%len(nodes)]
		data, ctrl := fmt.Sprintf("127.0.0.1:%d", 20000+2*i), fmt.Sprintf("127.0.0.1:%d", 20001+2*i)
		if _, err := control.NewLifecycleServiceClient(conn).CreateVolume(ctx, &control.CreateVolumeRequest{VolumeId: vol, SizeBytes: 1 << 20, ReplicationFactor: 1}); err != nil {
			t.Fatal(err)
		}
		if _, err := ws.RegisterWorkspaceBinding(ctx, &control.WorkspaceBinding{VolumeId: vol, ServerId: node, DataAddr: data, CtrlAddr: ctrl}); err != nil {
			t.Fatal(err)
		}
		if _, err := ws.PlaceWorkspace(ctx, &control.WorkspacePlacement{VolumeId: vol, ServerId: node, ReplicaId: "r1"}); err != nil {
			t.Fatal(err)
		}
		r.vols = append(r.vols, vol)
		r.server[vol] = node
		r.slots[node] = append(r.slots[node], &control.HeartbeatSlot{VolumeId: vol, ReplicaId: "r1", DataAddr: data, CtrlAddr: ctrl})
	}
	for _, n := range nodes {
		r.heartbeat(t, ctx, n)
	}
	// Tick until every volume has its line; the loop then has nothing to do.
	deadline := time.Now().Add(20 * time.Second)
	for {
		if _, err := h.RunLifecycleProductTick(); err != nil {
			t.Fatal(err)
		}
		missing := 0
		for _, v := range r.vols {
			if _, ok := h.Publisher().VolumeAuthorityLine(v); !ok {
				missing++
			}
		}
		if missing == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d volumes still without a line", missing)
		}
		time.Sleep(20 * time.Millisecond)
	}
	return r
}

func (r *idleRig) heartbeat(t *testing.T, ctx context.Context, node string) {
	t.Helper()
	if _, err := control.NewObservationServiceClient(r.conn).ReportHeartbeat(ctx, &control.HeartbeatReport{ReadsLevel: 1, ServerId: node, SentAt: timestamppb.Now(), Reachable: true, Eligible: true, Slots: r.slots[node]}); err != nil {
		t.Fatal(err)
	}
}

func (r *idleRig) verifiedEvents(vol string) int {
	n := 0
	for _, e := range r.h.events.list(vol) {
		if e.Type == "placement_verified" {
			n++
		}
	}
	return n
}

// An idle tick redoes the whole placement pass: every volume's placement is
// reconciled and verified again and appends another placement_verified event,
// though nothing it reads changed. With unchanged inputs the tick does none of
// that work.
func TestIdleProductTickSkipsUnchangedPlacementWork(t *testing.T) {
	noShadow(t)
	r := newIdleRig(t, 30, time.Minute)
	if _, err := r.h.RunLifecycleProductTick(); err != nil { // the settling tick: a no-op
		t.Fatal(err)
	}
	before := r.verifiedEvents("v000")
	for i := 0; i < 3; i++ {
		res, err := r.h.RunLifecycleProductTick()
		if err != nil {
			t.Fatal(err)
		}
		if res.PublishedAsks != 0 {
			t.Fatalf("idle tick %d published %d asks", i, res.PublishedAsks)
		}
	}
	if after := r.verifiedEvents("v000"); after != before {
		t.Fatalf("three idle ticks appended %d placement_verified events for v000; want 0", after-before)
	}
}

var (
	shadowMu         sync.Mutex
	shadowViolations []string
)

// TestMain runs every test of the package with the shadow check on: a tick
// that would skip runs its full pass anyway and any difference a skip would
// have hidden fails the run (an input nobody counted).
func TestMain(m *testing.M) {
	productLoopShadowCheck.Store(true)
	report := func(msg string) {
		shadowMu.Lock()
		shadowViolations = append(shadowViolations, msg)
		shadowMu.Unlock()
	}
	productLoopShadowViolation.Store(&report)
	code := m.Run()
	fmt.Fprintf(os.Stderr, "product loop shadow check: %d comparisons, %d voided (another input moved), %d violations\n",
		productLoopShadowCompared.Load(), productLoopShadowVoided.Load(), len(shadowViolations))
	if len(shadowViolations) > 0 {
		fmt.Fprintf(os.Stderr, "product loop shadow check: %d violations:\n%s\n", len(shadowViolations), strings.Join(shadowViolations, "\n"))
		if code == 0 {
			code = 1
		}
	}
	os.Exit(code)
}

// noShadow turns the shadow check off for a test that asserts the skip
// itself.
func noShadow(t *testing.T) {
	productLoopShadowCheck.Store(false)
	t.Cleanup(func() { productLoopShadowCheck.Store(true) })
}

// fullTick runs one tick and reports whether it ran the placement pass in
// full (a reused pass verifies nothing). The event ring is shared and
// bounded, so the tick result, not an event count, tells the two apart.
func (r *idleRig) fullTick(t *testing.T) bool {
	t.Helper()
	res, err := r.h.RunLifecycleProductTick()
	if err != nil {
		t.Fatal(err)
	}
	return res.VerifiedPlacements > 0
}

// settle ticks until a tick reuses the last pass.
func (r *idleRig) settle(t *testing.T) {
	t.Helper()
	for i := 0; i < 5; i++ {
		if !r.fullTick(t) {
			return
		}
	}
	t.Fatal("the loop never reached a reused pass")
}

// Each term of the skip key is consulted: a change of that input alone makes
// the next tick run the full pass. setup runs before the loop settles.
func TestSkippedTickActsOnEachCountedChange(t *testing.T) {
	noShadow(t)
	ctx := context.Background()
	atLevel0 := func(t *testing.T, r *idleRig) { r.h.format.v.Store(0) }
	for _, c := range []struct {
		name   string
		setup  func(t *testing.T, r *idleRig)
		mutate func(t *testing.T, r *idleRig)
	}{
		{name: "volume created", mutate: func(t *testing.T, r *idleRig) {
			if _, err := r.h.Lifecycle().Volumes.CreateVolume(lifecycle.VolumeSpec{VolumeID: "zz", SizeBytes: 1 << 20, ReplicationFactor: 1}); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "deletion reserved", mutate: func(t *testing.T, r *idleRig) {
			if _, err := r.h.Lifecycle().Deletions.Admit("zz", "t1"); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "node registered", mutate: func(t *testing.T, r *idleRig) {
			if _, err := r.h.Lifecycle().Nodes.RegisterNode(lifecycle.NodeRegistration{ServerID: "node-9", DataAddr: "127.0.0.1:9299", CtrlAddr: "127.0.0.1:9199"}); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "placement applied", mutate: func(t *testing.T, r *idleRig) {
			if _, err := r.h.Lifecycle().Placements.ApplyPlan(lifecycle.PlacementPlan{VolumeID: "zz", DesiredRF: 1, Candidates: []lifecycle.PlacementCandidate{{VolumeID: "zz", ServerID: "node-0", ReplicaID: "r1", Source: lifecycle.PlacementSourceExistingReplica, DataAddr: "127.0.0.1:29998", CtrlAddr: "127.0.0.1:29999"}}}); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "binding registered", mutate: func(t *testing.T, r *idleRig) {
			if err := r.h.Lifecycle().WorkspaceBindings.Register(lifecycle.WorkspaceBinding{VolumeID: "zz", ServerID: "node-0", DataAddr: "127.0.0.1:29998", CtrlAddr: "127.0.0.1:29999"}); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "slot content changed", mutate: func(t *testing.T, r *idleRig) {
			slot := r.slots["node-0"][0]
			slot.Reachable = !slot.Reachable // a content change, whatever the rig sent
			r.heartbeat(t, ctx, "node-0")
		}},
		{name: "line refreshed", mutate: func(t *testing.T, r *idleRig) {
			// The refresh the loop sends for a restarted holder, here with no
			// heartbeat behind it: only the publisher's line moves.
			line, ok := r.h.Publisher().VolumeAuthorityLine("v000")
			if !ok {
				t.Fatal("v000 has no line")
			}
			ask := authority.AssignmentAsk{VolumeID: "v000", ReplicaID: line.ReplicaID, DataAddr: line.DataAddr, CtrlAddr: line.CtrlAddr, Intent: authority.IntentRefreshEndpoint, Incarnation: "refreshed",
				ExpectCurrent: &authority.ExpectedLine{ReplicaID: line.ReplicaID, Epoch: line.Epoch, DataAddr: line.DataAddr, CtrlAddr: line.CtrlAddr}}
			if err := r.h.ctrl.SubmitAssignmentAsk(ask); err != nil {
				t.Fatal(err)
			}
			deadline := time.Now().Add(5 * time.Second)
			for {
				if got, _ := r.h.Publisher().VolumeAuthorityLine("v000"); got.Incarnation == "refreshed" {
					return
				}
				if time.Now().After(deadline) {
					t.Fatal("the refresh of v000 was never published")
				}
				time.Sleep(10 * time.Millisecond)
			}
		}},
		{name: "format read reported", mutate: func(t *testing.T, r *idleRig) {
			r.h.reads.note("node-1", "zz", "p", 1)
		}},
		{name: "no-work set changed", mutate: func(t *testing.T, r *idleRig) {
			// The writers (spec retirement) store and count together.
			r.h.noWork.Store("zz", "deleted")
			r.h.noWorkChanges.Add(1)
		}},
		{name: "node co-located", mutate: func(t *testing.T, r *idleRig) {
			if r.h.journal == nil {
				t.Skip("no journal isolation in this build")
			}
			if colocated, _ := r.h.journal.observe("node-9", r.h.journal.self); !colocated {
				t.Fatal("the store's own identity was not co-located")
			}
		}},
		{name: "admission level raised", setup: atLevel0, mutate: func(t *testing.T, r *idleRig) {
			r.h.formatFinalizing.Store(true)
		}},
		{name: "format level raised", setup: func(t *testing.T, r *idleRig) {
			atLevel0(t, r)
			r.h.formatFinalizing.Store(true) // admission stays 1 across the raise
		}, mutate: func(t *testing.T, r *idleRig) {
			r.h.format.v.Store(1)
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newIdleRig(t, 6, time.Minute)
			if c.setup != nil {
				c.setup(t, r)
			}
			r.settle(t)
			c.mutate(t, r)
			if !r.fullTick(t) {
				t.Fatalf("the tick after %q reused the last pass", c.name)
			}
		})
	}
}

// fakeLoopClock makes the product loop read *now instead of time.Now.
func fakeLoopClock(r *idleRig) *time.Time {
	now := time.Now()
	r.h.workspaceMu.Lock()
	r.h.productLoopClock = func() time.Time { return now }
	r.h.workspaceMu.Unlock()
	return &now
}

// settleAt moves the loop's clock to at and ticks until a tick reuses the
// pass there: the reuse point is then at most a tick before at.
func (r *idleRig) settleAt(t *testing.T, clock *time.Time, at time.Time) {
	t.Helper()
	r.h.workspaceMu.Lock()
	*clock = at
	r.h.workspaceMu.Unlock()
	r.settle(t)
}

// The observation store's next deadline passing, with no heartbeat and no
// count moving, makes the next tick full: an expiry is acted on when due,
// not at the safety bound.
func TestSkippedTickActsAtObservationDeadline(t *testing.T) {
	noShadow(t)
	r := newIdleRig(t, 6, time.Minute)
	clock := fakeLoopClock(r)
	d := r.h.obs.Store().NextDeadline()
	if d.IsZero() {
		t.Fatal("no observation deadline to pass")
	}
	r.settleAt(t, clock, d.Add(-time.Second))
	if r.fullTick(t) {
		t.Fatal("a tick before the deadline ran the full pass")
	}
	r.h.workspaceMu.Lock()
	*clock = d.Add(time.Millisecond) // well inside the safety bound (15 s)
	r.h.workspaceMu.Unlock()
	if !r.fullTick(t) {
		t.Fatalf("the tick after the observation deadline %v reused the pass", d)
	}
}

// A format read that reconcile may consult and that is pruned by time (its
// volume not served) makes the next tick full when the prune is due.
func TestSkippedTickActsAtFormatReadPrune(t *testing.T) {
	noShadow(t)
	r := newIdleRig(t, 6, time.Minute)
	r.h.format.v.Store(0)
	r.h.formatFinalizing.Store(true) // admission level 1: reconcile consults reads
	// A shorter reads window puts the prune well before every observation
	// deadline (the freshness window), so only the prune can end the skip.
	r.h.reads.mu.Lock()
	r.h.reads.window = 30 * time.Second
	r.h.reads.mu.Unlock()
	r.h.reads.note("node-1", "ghost", "p", 1)
	clock := fakeLoopClock(r)
	prune := r.h.reads.nextPrune(r.h.servedBy, []string{"node-1"})
	if d := r.h.obs.Store().NextDeadline(); prune.IsZero() || !prune.Before(d) {
		t.Fatalf("prune %v not before the observation deadline %v", prune, d)
	}
	r.settleAt(t, clock, prune.Add(-time.Second))
	if r.fullTick(t) {
		t.Fatal("a tick before the prune ran the full pass")
	}
	r.h.workspaceMu.Lock()
	*clock = prune.Add(time.Millisecond)
	r.h.workspaceMu.Unlock()
	if !r.fullTick(t) {
		t.Fatalf("the tick after the format read's prune %v reused the pass", prune)
	}
}

// A holder restarted at the same addresses reports a new incarnation: the
// line issued for the dead process is refreshed for the new one, also while
// the loop has been reusing its pass.
func TestSkippedTickRefreshesRestartedHolder(t *testing.T) {
	noShadow(t)
	r := newIdleRig(t, 6, time.Minute)
	r.settle(t)
	r.slots["node-0"][0].Incarnation = "restarted"
	r.heartbeat(t, context.Background(), "node-0")
	res, err := r.h.RunLifecycleProductTick()
	if err != nil {
		t.Fatal(err)
	}
	if res.PublishedAsks == 0 {
		t.Fatalf("the restarted holder of %s got no refresh: %+v", r.slots["node-0"][0].VolumeId, res)
	}
}

// gateHookBindings runs hook on the first binding read, which in a reused
// tick is the gate's, made without workspaceMu.
type gateHookBindings struct {
	*lifecycle.WorkspaceBindingStore
	hook  func()
	fired atomic.Bool
}

func (b *gateHookBindings) Get(volume string) ([]lifecycle.WorkspaceBinding, bool, error) {
	if b.fired.CompareAndSwap(false, true) {
		b.hook()
	}
	return b.WorkspaceBindingStore.Get(volume)
}

// A holder that restarts while a reused tick's gate runs unlocked is
// refreshed by that same tick, as a full tick's second verify would.
func TestSkippedTickRefreshesHolderRestartedDuringGate(t *testing.T) {
	noShadow(t)
	r := newIdleRig(t, 6, time.Minute)
	r.settle(t)
	bindings := &gateHookBindings{WorkspaceBindingStore: r.h.Lifecycle().WorkspaceBindings.(*lifecycle.WorkspaceBindingStore)}
	bindings.hook = func() {
		r.slots["node-0"][0].Incarnation = "restarted"
		r.heartbeat(t, context.Background(), "node-0")
	}
	r.h.workspaceMu.Lock()
	r.h.lifecycle.WorkspaceBindings = bindings
	r.h.workspaceMu.Unlock()
	res, err := r.h.RunLifecycleProductTick()
	if err != nil {
		t.Fatal(err)
	}
	if !bindings.fired.Load() {
		t.Fatal("the tick read no binding")
	}
	if res.PublishedAsks == 0 {
		t.Fatalf("the holder of %s restarted during the gate got no refresh: %+v", r.slots["node-0"][0].VolumeId, res)
	}
}

// A reused tick whose ready placements change while its gate runs unlocked
// ends after the gate: its captured placements are neither verified again
// nor asked for. The next tick runs in full.
func TestSkippedTickEndsWhenPlacementsChangeDuringGate(t *testing.T) {
	noShadow(t)
	r := newIdleRig(t, 6, time.Minute)
	r.settle(t)
	placements := r.h.Lifecycle().Placements
	bindings := &gateHookBindings{WorkspaceBindingStore: r.h.Lifecycle().WorkspaceBindings.(*lifecycle.WorkspaceBindingStore)}
	bindings.hook = func() {
		if err := placements.DeletePlacement(r.vols[len(r.vols)-1]); err != nil {
			t.Error(err)
		}
	}
	r.h.workspaceMu.Lock()
	r.h.lifecycle.WorkspaceBindings = bindings
	r.h.workspaceMu.Unlock()
	res, err := r.h.RunLifecycleProductTick()
	if err != nil {
		t.Fatal(err)
	}
	if !bindings.fired.Load() {
		t.Fatal("the tick read no binding")
	}
	if res.SkippedCurrent != 0 || res.SkippedUnverified != 0 || res.PublishedAsks != 0 {
		t.Fatalf("the tick went past its gate after the placements changed: %+v", res)
	}
	if !r.fullTick(t) {
		t.Fatal("the tick after the placements changed reused the pass")
	}
}

// Live heartbeats refresh timestamps only: the loop keeps reusing its pass
// and runs it in full only at the safety bound (a quarter window), not on
// every heartbeat or tick.
func TestHeartbeatsKeepSkippingUntilSafetyBound(t *testing.T) {
	noShadow(t)
	const window = 2 * time.Second
	r := newIdleRig(t, 6, window)
	r.settle(t)
	ctx := context.Background()
	ticks, full := 0, 0
	end := time.Now().Add(3 * time.Second)
	nextBeat := time.Now()
	for time.Now().Before(end) {
		if !time.Now().Before(nextBeat) {
			for _, n := range []string{"node-0", "node-1", "node-2"} {
				r.heartbeat(t, ctx, n)
			}
			nextBeat = time.Now().Add(200 * time.Millisecond)
		}
		if r.fullTick(t) {
			full++
		}
		ticks++
		time.Sleep(50 * time.Millisecond)
	}
	// 3 s at a 0.5 s bound: about 6 full passes; without the skip, one per tick.
	if full < 3 || full > 9 {
		t.Fatalf("%d full passes in %d ticks over 3 s with a %v window; want 3..9 (the safety bound's)", full, ticks, window)
	}
}

// A placed RF1 volume whose holder reports no slot (stopped, parked, down)
// stays unverified; idle ticks still reuse the pass, so the loop is not back
// to full passes during exactly the outage it should stay light in.
func TestIdleTicksSkipWithOneSilentRF1Volume(t *testing.T) {
	noShadow(t)
	r := newIdleRig(t, 6, time.Minute)
	ctx := context.Background()
	const vol = "silent"
	if _, err := control.NewLifecycleServiceClient(r.conn).CreateVolume(ctx, &control.CreateVolumeRequest{VolumeId: vol, SizeBytes: 1 << 20, ReplicationFactor: 1}); err != nil {
		t.Fatal(err)
	}
	ws := control.NewWorkspaceServiceClient(r.conn)
	if _, err := ws.RegisterWorkspaceBinding(ctx, &control.WorkspaceBinding{VolumeId: vol, ServerId: "node-0", DataAddr: "127.0.0.1:29990", CtrlAddr: "127.0.0.1:29991"}); err != nil {
		t.Fatal(err)
	}
	if _, err := ws.PlaceWorkspace(ctx, &control.WorkspacePlacement{VolumeId: vol, ServerId: "node-0", ReplicaId: "r1"}); err != nil {
		t.Fatal(err)
	}
	res, err := r.h.RunLifecycleProductTick()
	if err != nil {
		t.Fatal(err)
	}
	if res.SkippedUnverified == 0 {
		t.Fatalf("the silent volume was not left unverified: %+v", res)
	}
	r.settle(t)
	for i := 0; i < 3; i++ {
		if r.fullTick(t) {
			t.Fatalf("idle tick %d ran the full pass with one silent RF1 volume present", i+1)
		}
	}
}

// The shadow check compares at all: on an idle cluster, ticks that would
// skip run their full pass and are compared (the package's "no violation"
// has this denominator at least).
func TestShadowCheckComparesIdleTicks(t *testing.T) {
	if !productLoopShadowCheck.Load() {
		t.Skip("shadow check off")
	}
	r := newIdleRig(t, 6, time.Minute)
	before := productLoopShadowCompared.Load()
	for i := 0; i < 4; i++ {
		if _, err := r.h.RunLifecycleProductTick(); err != nil {
			t.Fatal(err)
		}
	}
	if productLoopShadowCompared.Load() == before {
		t.Fatal("four idle ticks with the shadow check on made no comparison")
	}
}
