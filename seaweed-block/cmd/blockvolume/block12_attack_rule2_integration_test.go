//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// Block 1.2, an adversarial check of rule 2 at process level.
// A filer front in the test can, for HEAD updates of the volume, (a) apply and lose the reply until the caller
// gives up, (b) drop without applying (no answer), (c) answer NotFound without applying (a refusal: the
// client maps it to ErrPrecondition). It logs every HEAD update it sees with the time.

type headFault int

const (
	faultNone headFault = iota
	faultApplyLoseReply
	faultDropNoAnswer
	faultRefuseNotFound
	faultApplyRefuse // applied, then answered NotFound (a wrong refusal of a write that landed)
	faultHoldLate    // held unapplied and unanswered; releaseHeld applies it later, as it was sent
	faultHeldFirst   // the held updates land first, then this one is sent (its condition then fails)
	faultSubstitute  // TEST-ONLY MUTANT: this update is replaced by p.substitute(r) (its condition kept)
	// faultApplyForeignLoseReply: applied, then p.foreign writes another writer's record over it, then the
	// reply is lost until the caller gives up (the front does all three: no race with the caller's write bound).
	faultApplyForeignLoseReply
	faultHoldReply // applied; p.landed is closed, and the good answer waits for the closing of p.answer
)

type faultFiler struct {
	*snapshotFilerBoundary
	mu     sync.Mutex
	plan   []headFault   // consumed one per HEAD update
	seen   []string      // "time fault expected->next"
	holdRd bool          // HEAD lookups hang until the caller gives up (store away for reads)
	holdWr bool          // HEAD updates hang until the caller gives up and are not applied (store away for writes)
	holdAt string        // "": all updates are held; "commit": only those that end a save with a new position
	begun  chan struct{} // closed when one of these begins a save; with holdAt "commit", when one ends it
	goOn   chan struct{} // closed: the held updates are passed on, those whose caller still waits
	atRead func(n int)   // called before the n-th HEAD lookup since setAtRead is answered; nil: not used
	reads  int
	name   string // the record's entry name in dir (empty: a master-path volume's HEAD)
	held   []*filerpb.UpdateEntryRequest
	// landed and answer are of the one faultHoldReply.
	landed, answer chan struct{}
	// substitute builds the mutant record write for faultSubstitute from the
	// caller's own request (nil: send the caller's).
	substitute func(r *filerpb.UpdateEntryRequest) *filerpb.UpdateEntryRequest

	// holdRdAtFault: the first armed fault that fires also turns holdRd on:
	// the write's outcome cannot be settled by a read after it.
	holdRdAtFault bool

	// foreign writes another writer's record for faultApplyForeignLoseReply; foreignErr is its answer and
	// foreignRec the record read back from the store right after it (nil: not landed or not read back).
	foreign    func() error
	foreignErr error
	foreignRec *filerpb.Entry

	// armCommit's faults are aimed by KIND, not by the count: one per COMMIT
	// write (a write that ends a snap session with a new position or image)
	// of a session that BEGAN after the arm; every other write passes. A
	// session of the holder's own that began before the arm (a scheduled
	// snapshot's) cannot take them.
	commitArmed bool
	commitPlan  []headFault
	armedSess   map[string]uint64 // session -> the record's position when it began
	aimed       []aimedCommit     // each commit write a commit fault took
	armedCommit int               // commit writes of sessions begun after the arm, faulted or not
	classified  int               // writes since the arm the front told apart (begin, commit, rollback)
}

// aimedCommit is a commit write an armCommit fault took: its session, the
// record's position when that session began, and the fault.
type aimedCommit struct {
	session string
	base    uint64
	fault   headFault
}

// heldRequests returns the held updates without applying them.
func (p *faultFiler) heldRequests() []*filerpb.UpdateEntryRequest {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]*filerpb.UpdateEntryRequest(nil), p.held...)
}

// releaseHeld applies every held update now, as sent, and returns each answer.
func (p *faultFiler) releaseHeld() []error {
	p.mu.Lock()
	held := p.held
	p.held = nil
	p.mu.Unlock()
	var out []error
	for _, r := range held {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_, err := p.backend.UpdateEntry(ctx, r)
		cancel()
		out = append(out, err)
	}
	return out
}

func newFaultFiler(t *testing.T, cluster *w4WeedCluster) *faultFiler {
	t.Helper()
	conn, err := grpc.NewClient(cluster.filerGRPC, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	p := &faultFiler{snapshotFilerBoundary: &snapshotFilerBoundary{backend: filerpb.NewSeaweedFilerClient(conn)}}
	_, gp, _ := net.SplitHostPort(cluster.filerGRPC)
	listener, err := net.Listen("tcp", net.JoinHostPort(testListenHost(), gp))
	if err != nil {
		t.Fatal(err)
	}
	backendURL, _ := url.Parse("http://" + cluster.filerHTTP)
	_, hp, _ := net.SplitHostPort(cluster.filerHTTP)
	httpListener, err := net.Listen("tcp", net.JoinHostPort(testListenHost(), hp))
	if err != nil {
		t.Fatal(err)
	}
	httpServer := &http.Server{Handler: httputil.NewSingleHostReverseProxy(backendURL), ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = httpServer.Serve(httpListener) }()
	server := grpc.NewServer()
	filerpb.RegisterSeaweedFilerServer(server, p)
	done := make(chan struct{})
	go func() { defer close(done); _ = server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		_ = listener.Close()
		<-done
		_ = httpServer.Close()
		_ = conn.Close()
	})
	cluster.filerGRPC = listener.Addr().String()
	cluster.filerHTTP = httpListener.Addr().String()
	return p
}

func (p *faultFiler) arm(plan ...headFault) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.plan = append([]headFault(nil), plan...)
	p.commitArmed, p.commitPlan = false, nil
}

// armCommit aims plan at the commit writes of the sessions that begin from
// now on, one fault per commit write (each send of a commit is one), and
// clears the count-based plan.
func (p *faultFiler) armCommit(plan ...headFault) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.plan = nil
	p.commitArmed, p.commitPlan = true, append([]headFault(nil), plan...)
	p.armedSess, p.aimed, p.armedCommit, p.classified = map[string]uint64{}, nil, 0, 0
}

// requireNotBlind fails FRONT BLIND when the holder logged a session's begin
// or commit of the record after the arm (logged) while the front told none
// of the writes it passed apart: a front that cannot read the record would
// otherwise show up as a wrong exit, not by name.
func (p *faultFiler) requireNotBlind(t *testing.T, logged int) {
	t.Helper()
	p.mu.Lock()
	n := p.classified
	p.mu.Unlock()
	if logged > 0 && n == 0 {
		t.Fatalf("FRONT BLIND: the holder logged %d session writes of the record after the arm, the front told none apart; it saw %v", logged, p.log())
	}
}

// requireFinalCommitAimed fails unless the armCommit faults took every commit
// write of a session begun after the arm, and all of one session: the stop's
// final cut, the only session the test lets begin after the arm. It returns
// that session's aimed writes.
func (p *faultFiler) requireFinalCommitAimed(t *testing.T) []aimedCommit {
	t.Helper()
	p.mu.Lock()
	hit, all := append([]aimedCommit(nil), p.aimed...), p.armedCommit
	p.mu.Unlock()
	if len(hit) == 0 {
		t.Fatalf("NOT AIMED: no commit write of a session begun after the arm took a fault; the front saw %v", p.log())
	}
	if all != len(hit) {
		t.Fatalf("NOT AIMED: %d commit writes of sessions begun after the arm, %d faulted; the front saw %v", all, len(hit), p.log())
	}
	for _, h := range hit {
		if h.session != hit[0].session {
			t.Fatalf("NOT AIMED: the faults took commits of two sessions (%s, %s), not one final cut; the front saw %v", hit[0].session, h.session, p.log())
		}
	}
	return hit
}

// decodeRecord decodes a record entry the way its reader does: a named
// record (the front watches a named entry) carries its identity in its
// content, a volume's HEAD is decoded against the volume's id.
func (p *faultFiler) decodeRecord(e *filerpb.Entry) (layout.Head, error) {
	if p.name == "" {
		return chunkstore.DecodeLayoutHeadEntry(e, p.id)
	}
	gen, err := strconv.ParseUint(string(e.GetExtended()["swb.layout.gen"]), 10, 64)
	if err != nil {
		return layout.Head{}, err
	}
	h, got, err := layout.DecodeNamedHead(e.GetContent(), gen, nil)
	if err != nil {
		return layout.Head{}, err
	}
	if got.ID != p.id {
		return layout.Head{}, layout.ErrIdentity
	}
	return h, nil
}

// headWriteKind classifies the HEAD update r against the record stored now:
// "begin" opens a snap session, "commit" ends one with a new position or
// image, "rollback" ends one with neither; "" is any other write. session
// is the snap session's; base the stored record's position.
func (p *faultFiler) headWriteKind(r *filerpb.UpdateEntryRequest) (kind, session string, base uint64) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cur, err := p.backend.LookupDirectoryEntry(ctx, &filerpb.LookupDirectoryEntryRequest{Directory: p.dir, Name: r.Entry.GetName()})
	if err != nil {
		return "", "", 0
	}
	prev, err := p.decodeRecord(cur.Entry)
	if err != nil {
		return "", "", 0
	}
	next, err := p.decodeRecord(r.Entry)
	if err != nil {
		return "", "", prev.Position
	}
	switch {
	case next.Activity.Kind == layout.ActSnap && prev.Activity.Kind != layout.ActSnap:
		return "begin", next.Activity.Session, prev.Position
	case prev.Activity.Kind == layout.ActSnap && next.Activity.Kind != layout.ActSnap:
		if next.Position != prev.Position || !sameRoot(prev.Current, next.Current) {
			return "commit", prev.Activity.Session, prev.Position
		}
		return "rollback", prev.Activity.Session, prev.Position
	}
	return "", "", prev.Position
}

func sameRoot(a, b *layout.RootName) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func (p *faultFiler) setHoldReads(on bool) {
	p.mu.Lock()
	p.holdRd = on
	p.mu.Unlock()
}

func (p *faultFiler) setHoldWrites(on bool) {
	p.mu.Lock()
	if p.holdWr, p.holdAt = on, ""; on {
		p.begun, p.goOn = make(chan struct{}), make(chan struct{})
	}
	p.mu.Unlock()
}

// holdCommit holds the next update that ends a save with a new position: the save's
// content is fixed then. passHeldWrites lets it go on.
func (p *faultFiler) holdCommit() {
	p.setHoldWrites(true)
	p.mu.Lock()
	p.holdAt = "commit"
	p.mu.Unlock()
}

// passHeldWrites ends setHoldWrites: the updates that wait are applied as they were sent.
func (p *faultFiler) passHeldWrites() {
	p.mu.Lock()
	p.holdWr = false
	close(p.goOn)
	p.mu.Unlock()
}

// saveHeld is closed when an update that begins a save was held since setHoldWrites,
// or one that ends a save since holdCommit.
func (p *faultFiler) saveHeld() <-chan struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.begun
}

// setAtRead: f runs before each HEAD lookup from now on is answered, with its
// number (1 for the first).
func (p *faultFiler) setAtRead(f func(n int)) {
	p.mu.Lock()
	p.atRead, p.reads = f, 0
	p.mu.Unlock()
}

func (p *faultFiler) log() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.seen...)
}

func (p *faultFiler) isHead(dir, name string) bool {
	want := p.name
	if want == "" {
		want = layout.HeadName
	}
	return p.dir != "" && dir == p.dir && name == want
}

func (p *faultFiler) UpdateEntry(ctx context.Context, r *filerpb.UpdateEntryRequest) (*filerpb.UpdateEntryResponse, error) {
	if !p.isHead(r.Directory, r.Entry.GetName()) {
		return p.backend.UpdateEntry(ctx, r)
	}
	p.mu.Lock()
	armed, hold, at, goOn := p.commitArmed, p.holdWr, p.holdAt, p.goOn
	p.mu.Unlock()
	if hold {
		kind, _, _ := p.headWriteKind(r)
		if kind == cmp.Or(at, "begin") {
			p.mu.Lock()
			select {
			case <-p.begun:
			default:
				close(p.begun)
			}
			p.mu.Unlock()
		}
		if at == "" || kind == at {
			select {
			case <-ctx.Done():
				return nil, status.Error(codes.Unavailable, "test: store away for writes, not applied")
			case <-goOn:
			}
		}
	}
	kind, session, base := "", "", uint64(0)
	if armed {
		kind, session, base = p.headWriteKind(r)
	}
	p.mu.Lock()
	f := faultNone
	if len(p.plan) > 0 {
		f, p.plan = p.plan[0], p.plan[1:]
	}
	if p.commitArmed {
		if kind != "" {
			p.classified++
		}
		switch {
		case kind == "begin":
			p.armedSess[session] = base
		case kind == "commit" && len(p.commitPlan) == 0:
			if _, ok := p.armedSess[session]; ok {
				p.armedCommit++
			}
		case kind == "commit" && len(p.commitPlan) > 0:
			if b, ok := p.armedSess[session]; ok {
				p.armedCommit++
				f, p.commitPlan = p.commitPlan[0], p.commitPlan[1:]
				p.aimed = append(p.aimed, aimedCommit{session: session, base: b, fault: f})
			}
		}
	}
	if f != faultNone && p.holdRdAtFault {
		p.holdRd = true
	}
	p.seen = append(p.seen, fmt.Sprintf("%s fault=%d expect=%s next=%s%s", time.Now().UTC().Format("15:04:05.000"), f,
		r.ExpectedExtended["swb.layout.gen"], r.Entry.Extended["swb.layout.gen"], map[bool]string{true: " " + kind + " " + session, false: ""}[kind != ""]))
	p.mu.Unlock()
	switch f {
	case faultApplyLoseReply:
		out, err := p.backend.UpdateEntry(context.Background(), r)
		<-ctx.Done()
		_ = out
		if err != nil {
			return nil, err
		}
		return nil, ctx.Err()
	case faultHoldReply:
		out, err := p.backend.UpdateEntry(context.Background(), r)
		if err != nil {
			return nil, err
		}
		close(p.landed)
		select {
		case <-p.answer:
			return out, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	case faultDropNoAnswer:
		<-ctx.Done()
		return nil, status.Error(codes.Unavailable, "test: dropped, not applied")
	case faultRefuseNotFound:
		return nil, status.Error(codes.NotFound, "test: refused (not found), not applied")
	case faultSubstitute:
		if p.substitute != nil {
			if m := p.substitute(r); m != nil {
				return p.backend.UpdateEntry(ctx, m)
			}
		}
		return p.backend.UpdateEntry(ctx, r)
	case faultHeldFirst:
		p.releaseHeld()
		return p.backend.UpdateEntry(ctx, r)
	case faultHoldLate:
		p.mu.Lock()
		p.held = append(p.held, r)
		p.mu.Unlock()
		<-ctx.Done()
		return nil, status.Error(codes.Unavailable, "test: held, not applied yet")
	case faultApplyForeignLoseReply:
		if _, err := p.backend.UpdateEntry(context.Background(), r); err != nil {
			return nil, err
		}
		ferr := p.foreign()
		var back *filerpb.Entry
		if ferr == nil {
			if rb, err := p.backend.LookupDirectoryEntry(context.Background(), &filerpb.LookupDirectoryEntryRequest{Directory: p.dir, Name: p.name}); err != nil { // R10 runs on a named record: p.name is set
				ferr = fmt.Errorf("the foreign record's read-back: %w", err)
			} else {
				back = rb.Entry
			}
		}
		p.mu.Lock()
		p.foreignErr, p.foreignRec = ferr, back
		p.mu.Unlock()
		<-ctx.Done()
		return nil, ctx.Err()
	case faultApplyRefuse:
		if _, err := p.backend.UpdateEntry(ctx, r); err != nil {
			return nil, err
		}
		return nil, status.Error(codes.NotFound, "test: applied, then answered refused (not found)")
	}
	return p.backend.UpdateEntry(ctx, r)
}

func (p *faultFiler) LookupDirectoryEntry(ctx context.Context, r *filerpb.LookupDirectoryEntryRequest) (*filerpb.LookupDirectoryEntryResponse, error) {
	p.mu.Lock()
	hold := p.holdRd && p.isHead(r.Directory, r.Name)
	var at func(int)
	if p.isHead(r.Directory, r.Name) && p.atRead != nil {
		p.reads++
		at = p.atRead
	}
	n := p.reads
	p.mu.Unlock()
	if at != nil {
		at(n)
	}
	if hold {
		<-ctx.Done()
		return nil, status.Error(codes.Unavailable, "test: store away for reads")
	}
	return p.backend.LookupDirectoryEntry(ctx, r)
}

// foreignHead writes HEAD directly at the store as another writer would (holder "intruder/r1", epoch+1, g+1),
// conditional on the generation it read; it returns the new generation.
func (p *faultFiler) foreignHead(t *testing.T) uint64 {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	r, err := p.backend.LookupDirectoryEntry(ctx, &filerpb.LookupDirectoryEntryRequest{Directory: p.dir, Name: layout.HeadName})
	if err != nil {
		t.Fatal(err)
	}
	h, err := chunkstore.DecodeLayoutHeadEntry(r.Entry, p.id)
	if err != nil {
		t.Fatal(err)
	}
	g := h.Gen
	h.Holder, h.ClaimID, h.Epoch = "intruder/r1", "ffffffffffffffffffffffffffffffff", h.Epoch+1
	raw, err := h.Encode()
	if err != nil {
		t.Fatal(err)
	}
	e := r.Entry
	e.Content = raw
	e.Attributes.FileSize = uint64(len(raw))
	e.Extended["swb.layout.gen"] = []byte(strconv.FormatUint(g+1, 10))
	if _, err := p.backend.UpdateEntry(ctx, &filerpb.UpdateEntryRequest{Directory: p.dir, Entry: e,
		ExpectedExtended: map[string][]byte{"swb.layout.gen": []byte(strconv.FormatUint(g, 10))}}); err != nil {
		t.Fatalf("the foreign HEAD write: %v", err)
	}
	return g + 1
}

func (p *faultFiler) headNow(t *testing.T) layout.Head {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	r, err := p.backend.LookupDirectoryEntry(ctx, &filerpb.LookupDirectoryEntryRequest{Directory: p.dir, Name: layout.HeadName})
	if err != nil {
		t.Fatal(err)
	}
	h, err := chunkstore.DecodeLayoutHeadEntry(r.Entry, p.id)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

type rule2Env struct {
	env    *handoffEnv
	f      *faultFiler
	holder *daemon
}

func startRule2(t *testing.T) *rule2Env {
	if testListenHost() != "127.0.0.1" {
		t.Fatal("the causal filer front requires loopback")
	}
	var f *faultFiler
	cluster := startWorkspaceWeedWith(t, t.TempDir(), w4WeedOpts{VolumeSizeLimitMB: 256, VolumeMax: 32,
		FilerBind: "127.0.0.2", FilerFront: func(c *w4WeedCluster) { f = newFaultFiler(t, c) }})
	env := startHandoffEnvOnCluster(t, 1, nil, nil, false, cluster)
	env.volExtra = []string{"--chunk-capture-interval", "0", "--chunk-snapshot-schedule", "off"}
	id, err := layout.ParseVolumeID(env.layoutID("v1"))
	if err != nil {
		t.Fatal(err)
	}
	f.id = id
	f.dir = path.Join(env.chunkPath, layout.VolumeDir("v1", id))
	holder := env.start(t, "blockvolume-s1", "s1")
	env.adopt(t, holder, "s1")
	return &rule2Env{env: env, f: f, holder: holder}
}

func (r *rule2Env) cut(t *testing.T, timeout string) (string, int) {
	out, errOut, code := r.env.h.cutRetryingBusy(t, "ops", "chunk", "cut", "--volume", "v1", "--status-addr", r.env.hosts["s1"].status, "--timeout", timeout)
	return trimTo(out+" | "+errOut, 400), code
}

// serveWindow probes guest write+flush+read every 2 s for d and returns how many were acknowledged.
func (r *rule2Env) serveWindow(t *testing.T, d time.Duration, tag string) (acked, tried int) {
	end := time.Now().Add(d)
	for i := 0; time.Now().Before(end); i++ {
		tried++
		if r.env.probe(t, "s1", uint64(20+i%8), fmt.Sprintf("%s-%06d", tag, i)) {
			acked++
		}
		ctx, cancel := waits.Deadline(t, context.Background(), 2*time.Second)
		<-ctx.Done()
		cancel()
	}
	return acked, tried
}

func holderLog(t *testing.T, d *daemon, subs ...string) {
	raw, _ := os.ReadFile(d.log)
	n := 0
	for _, l := range strings.Split(string(raw), "\n") {
		for _, s := range subs {
			if strings.Contains(l, s) && !strings.Contains(l, "dial tcp") {
				if n++; n <= 25 {
					t.Logf("%s| %s", d.name, trimTo(l, 300))
				}
				break
			}
		}
	}
}

// (R10) A NAMED volume's own record write lands; before the store answers, another writer's record goes over it
// (Live, another holder and copy, epoch+1) and is read back from the store; then the reply is lost. The holder
// settles by reading the record, finds the binding gone and ends. Released on four observations, none inferred from
// timing: the foreign record read back from the store; the guest's own I/O actually refused, or cut off by the exit; exit 75 binding_lost;
// the record afterwards byte-for-byte the foreign one (the holder wrote nothing over it). The exact rule that no
// write is admitted after the latch is the unit row's (core/frontend/durable/block12_settler_loss_guest_io_test.go), not claimed here.
// RED CONTROL (SWBLOCK_R10_CONTROL=unbound): the same loss on a volume without a name, which has no binding
// (in 1.2 it keeps the 1.1 lease rule): no binding_lost exit, so the row fails.
func TestBlock12AttackRule2_SettlerLossStopsGuestIO(t *testing.T) {
	if os.Getenv("SWBLOCK_R10_CONTROL") == "unbound" {
		r10UnboundControl(t)
		return
	}
	e := startNamedEnv(t)
	u := e.unit(t)
	c := e.dial(t, u, 90*time.Second)
	e.f.foreign = func() error {
		return e.writeRecordErr(func(h *layout.Head) {
			h.State, h.Holder, h.ClaimID, h.Epoch = layout.StateLive, "intruder/r1", "ffffffffffffffffffffffffffffffff", h.Epoch+1
		})
	}
	e.f.arm(faultApplyForeignLoseReply)
	const bound = 2 * time.Minute
	g := guestUntilRefused(c, 4096, bound, "r10")
	code := u.awaitExit(120 * time.Second)
	c.close()
	e.f.mu.Lock()
	foreignErr, foreign := e.f.foreignErr, e.f.foreignRec
	e.f.mu.Unlock()
	t.Logf("OBSERVED store front: %v; foreign write err %v; guest: %d flushes acknowledged, then at %s answered %v / other %v; exit %d",
		e.f.log(), foreignErr, g.acked, g.at.Round(time.Millisecond), g.answered, g.other, code)
	if foreignErr != nil || foreign == nil {
		t.Fatalf("setup: the foreign record did not land and read back (err %v); store front saw %v", foreignErr, e.f.log())
	}
	gen, err := strconv.ParseUint(string(foreign.Extended["swb.layout.gen"]), 10, 64)
	if err != nil {
		t.Fatalf("the foreign record's generation: %v", err)
	}
	if h, _, err := layout.DecodeNamedHead(foreign.Content, gen, nil); err != nil || h.Holder != "intruder/r1" {
		t.Fatalf("the foreign record read back is not the other writer's (holder %q, err %v)", h.Holder, err)
	}
	switch {
	case g.answered != nil && g.at <= bound:
	case g.answered != nil:
		t.Errorf("the guest's refusal (%v) completed %s after the loop began, past the %s bound", g.answered, g.at, bound)
	case connectionClosed(g.other) && g.at <= bound && code == 75 && u.cur.has("binding_lost"):
		// The exit came first. It closes the guest's connection before it stops the
		// writes in progress, so that none is answered as failed for good
		// (core/frontend/nvme/target.go, handleConn): the command in flight then
		// has no answer, and the guest counts it as not done.
		t.Logf("the process exited binding_lost with a guest command in flight, and closed its connection: %v", g.other)
	case g.other != nil:
		t.Errorf("the guest's I/O ended after %s without an answered refusal: %v (a timeout, a malformed reply, or a disconnect past the %s bound or without the exit binding_lost is not a refusal)", g.at, g.other, bound)
	default:
		t.Errorf("the guest's I/O was never refused within %s after the binding was lost (%d flushes acknowledged)", bound, g.acked)
	}
	if code != 75 || !u.cur.has("binding_lost") {
		t.Errorf("the lost binding ended the process with %d (want 75 binding_lost); its log ends:\n%s", code, u.cur.tail(30))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	now, err := e.f.backend.LookupDirectoryEntry(ctx, &filerpb.LookupDirectoryEntryRequest{Directory: e.f.dir, Name: e.f.name})
	if err != nil {
		t.Fatalf("the record after the loss: %v", err)
	}
	if !bytes.Equal(now.Entry.Content, foreign.Content) || string(now.Entry.Extended["swb.layout.gen"]) != string(foreign.Extended["swb.layout.gen"]) {
		t.Errorf("the record changed after the foreign write (gen %s -> %s): the holder wrote over the other writer's record",
			foreign.Extended["swb.layout.gen"], now.Entry.Extended["swb.layout.gen"])
	}
}

// r10UnboundControl is R10's old form on a volume without a name: no binding, so no settler stops it.
func r10UnboundControl(t *testing.T) {
	t.Logf("RED CONTROL: R10 with the binding off (a volume without a name)")
	r := startRule2(t)
	r.env.writeBlock(t, "s1", 0, pattern("r10-acked-000001"))
	before := r.f.headNow(t).Gen
	r.f.arm(faultApplyLoseReply)
	done := make(chan string, 1)
	go func() { out, code := r.cut(t, "20s"); done <- fmt.Sprintf("exit %d %s", code, out) }()
	ctx, cancel := waits.Deadline(t, context.Background(), 60*time.Second)
	defer cancel()
	if err := waits.Poll(ctx, "the begin lands", 200*time.Millisecond, func(context.Context) (bool, error) {
		return r.f.headNow(t).Gen > before, nil
	}); err != nil {
		t.Fatal(err)
	}
	foreign := r.f.foreignHead(t)
	t.Logf("OBSERVED begin landed (g%d), reply held; foreign HEAD written at g%d", before+1, foreign)
	first, _ := waits.Recv(ctx, "the cut answers", done)
	t.Logf("OBSERVED the cut: %s", first)
	settled := time.Now()
	acked, tried := r.serveWindow(t, 20*time.Second, "r10-probe")
	t.Logf("OBSERVED guest probes in the 20 s after the cut answered (no binding, so no settler read): %d of %d acknowledged", acked, tried)
	t.Logf("OBSERVED HEAD updates seen by the front: %v", r.f.log())
	out, code := r.cut(t, "20s")
	t.Logf("OBSERVED a cut afterwards: exit %d %s", code, out)
	holderLog(t, r.holder, "lost the volume", "fenc", "settle", "exiting", "not serving")
	_ = settled
	if acked > 0 {
		t.Errorf("RED CONTROL (R10, no binding): the holder acknowledged %d guest writes after a different higher record was written", acked)
	}
}

func trimTo(s string, n int) string {
	s = strings.TrimSpace(s)
	if len(s) > n {
		return s[:n] + "..."
	}
	return s
}
