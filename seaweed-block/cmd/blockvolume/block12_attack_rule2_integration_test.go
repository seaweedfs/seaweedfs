//go:build linux && subprocess && chunkstore_integration

package main_test

import (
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
)

type faultFiler struct {
	*snapshotFilerBoundary
	mu     sync.Mutex
	plan   []headFault // consumed one per HEAD update
	seen   []string    // "time fault expected->next"
	holdRd bool        // HEAD lookups hang until the caller gives up (store away for reads)
	name   string      // the record's entry name in dir (empty: a master-path volume's HEAD)
	held   []*filerpb.UpdateEntryRequest
	// substitute builds the mutant record write for faultSubstitute from the
	// caller's own request (nil: send the caller's).
	substitute func(r *filerpb.UpdateEntryRequest) *filerpb.UpdateEntryRequest

	// holdRdAtFault: the first armed fault that fires also turns holdRd on:
	// the write's outcome cannot be settled by a read after it.
	holdRdAtFault bool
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
}

func (p *faultFiler) setHoldReads(on bool) {
	p.mu.Lock()
	p.holdRd = on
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
	f := faultNone
	if len(p.plan) > 0 {
		f, p.plan = p.plan[0], p.plan[1:]
	}
	if f != faultNone && p.holdRdAtFault {
		p.holdRd = true
	}
	p.seen = append(p.seen, fmt.Sprintf("%s fault=%d expect=%s next=%s", time.Now().UTC().Format("15:04:05.000"), f,
		r.ExpectedExtended["swb.layout.gen"], r.Entry.Extended["swb.layout.gen"]))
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
	p.mu.Unlock()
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
	out, errOut, code := r.env.h.run(t, "ops", "chunk", "cut", "--volume", "v1", "--status-addr", r.env.hosts["s1"].status, "--timeout", timeout)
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

// A record write's reply is lost (the write landed); meanwhile another writer moves the
// record higher. The background settler reads a different higher record and latches the loss. Property: the
// holder admits no guest write after that.
func TestBlock12AttackRule2_SettlerLossStopsGuestIO(t *testing.T) {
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
	t.Logf("OBSERVED guest probes in the 20 s after the settler's read of the foreign record: %d of %d acknowledged", acked, tried)
	t.Logf("OBSERVED HEAD updates seen by the front: %v", r.f.log())
	out, code := r.cut(t, "20s")
	t.Logf("OBSERVED a cut afterwards: exit %d %s", code, out)
	holderLog(t, r.holder, "lost the volume", "fenc", "settle", "exiting", "not serving")
	_ = settled
	if acked > 0 {
		t.Errorf("VIOLATION (R10): the holder acknowledged %d guest writes after its settler read a different higher record (lost)", acked)
	}
}

// A STATED LIMIT, asserted (not left red). The limit, word for word:
const r9Limit = "A resend refused while the record has not moved ends the binding. One wrong store answer thus stops a " +
	"healthy holder, and after F4 it refuses guest writes. A restart recovers it (T2's second half)."

// r9RestartBound is the bound this test holds a restart to (restarts measured on the test machines took well under it).
const r9RestartBound = 60 * time.Second

// After a dropped begin and a refused resend on an unchanged record, the holder stops (exit 78, head_fenced: the
// binding ended; 75 is the opening stop, a different case), nothing else
// writes the record, and a restart with the same arguments serves again within r9RestartBound with every
// acknowledged write intact.
func TestBlock12AttackRule2_RefusedResendOnUnchangedRecord(t *testing.T) {
	t.Logf("LIMIT: %s", r9Limit)
	t.Logf("LIMIT: today the unit does NOT restart this exit: a restart by the operator or the platform recovers it")
	r := startRule2(t)
	acked := map[uint64][]byte{0: pattern("r09-acked-000001"), 1024: pattern("r09-acked-000002")}
	for lba, b := range acked {
		r.env.writeBlock(t, "s1", lba, b)
	}
	before := r.f.headNow(t)
	r.f.arm(faultDropNoAnswer, faultRefuseNotFound)
	out, code := r.cut(t, "30s")
	t.Logf("OBSERVED the cut with the dropped begin and the refused resend: exit %d %s", code, out)
	n := len(r.f.log())
	ended := r.holder.wait(90 * time.Second)
	t.Logf("OBSERVED holder after the refused resend: %v", ended)
	if ended == nil || !strings.Contains(ended.Error(), "exit status 78") || !r.holder.has("reason=head_fenced") {
		t.Errorf("LIMIT BROKEN: the holder did not stop fenced (exit 78, reason=head_fenced) after the refused resend (got %v)", ended)
		if ended != nil && strings.Contains(ended.Error(), "still running") {
			if r.env.probe(t, "s1", 3, "r09-after-000001") {
				t.Errorf("LIMIT BROKEN: the holder still acknowledges guest writes after the refused resend")
			}
			r.holder.kill(t)
		}
	}
	after := r.f.headNow(t)
	// Nothing after the refused resend itself (the settler sends it after the cut answers): find it, count past it.
	log := r.f.log()
	refused := -1
	for i, e := range log {
		if strings.Contains(e, fmt.Sprintf("fault=%d ", faultRefuseNotFound)) {
			refused = i
		}
	}
	if refused < 0 {
		t.Fatalf("the refused resend never reached the store front: %v", log)
	}
	_ = n
	if late := log[refused+1:]; len(late) != 0 || after.Gen != before.Gen {
		t.Errorf("LIMIT BROKEN: the record moved or was written after the refusal (g%d -> g%d, late updates %v)", before.Gen, after.Gen, late)
	}
	t.Logf("OBSERVED HEAD before g%d, after g%d (unchanged by anyone); updates seen: %v", before.Gen, after.Gen, r.f.log())
	began := time.Now()
	again := r.env.start(t, "blockvolume-s1-again", "s1")
	if !r.env.readyWithin(t, "s1", r9RestartBound) {
		holderLog(t, again, "refus", "fenc", "exiting", "failed")
		t.Fatalf("LIMIT BROKEN: the restart with the same arguments did not serve within %s", r9RestartBound)
	}
	t.Logf("OBSERVED restart served after %s (bound %s); HEAD now g%d", time.Since(began).Round(100*time.Millisecond), r9RestartBound, r.f.headNow(t).Gen)
	for lba, b := range acked {
		if got := r.env.readBlock(t, "s1", lba); string(got[:16]) != string(b[:16]) {
			t.Errorf("LIMIT BROKEN: acknowledged lba %d reads %q after the restart, want %q", lba, got[:16], b[:16])
		}
	}
	if !r.env.probe(t, "s1", 2, "r09-again-000001") {
		t.Errorf("LIMIT BROKEN: the restarted holder refuses a guest write")
	}
}

// A record write gets no answer (not landed) and the store stays away for reads, so the
// settler keeps retrying; the holder is stopped (SIGTERM). Property: no HEAD update reaches the store after the
// process has exited, and the next start restarts and serves.
func TestBlock12AttackRule2_GracefulStopWithUnresolvedWrite(t *testing.T) {
	r := startRule2(t)
	r.env.writeBlock(t, "s1", 0, pattern("r13-acked-000001"))
	r.f.arm(faultDropNoAnswer)
	r.f.setHoldReads(true)
	done := make(chan string, 1)
	go func() { out, code := r.cut(t, "15s"); done <- fmt.Sprintf("exit %d %s", code, out) }()
	ctx, cancel := waits.Deadline(t, context.Background(), 60*time.Second)
	defer cancel()
	first, _ := waits.Recv(ctx, "the cut answers", done)
	t.Logf("OBSERVED the cut with the dropped begin (reads away): %s", first)
	r.holder.term(t, 30*time.Second)
	stopped := time.Now().UTC()
	r.f.setHoldReads(false)
	n := len(r.f.log())
	quiet, qcancel := waits.Deadline(t, context.Background(), 10*time.Second)
	<-quiet.Done()
	qcancel()
	late := r.f.log()[n:]
	t.Logf("OBSERVED holder stopped at %s; HEAD updates before: %v; after the stop (10 s): %v", stopped.Format("15:04:05.000"), r.f.log()[:n], late)
	holderLog(t, r.holder, "exiting", "settle", "lost the volume", "head_write=")
	if len(late) > 0 {
		t.Errorf("VIOLATION (R13): %d HEAD updates reached the store after the holder exited", len(late))
	}
	again := r.env.start(t, "blockvolume-s1-again", "s1")
	if !r.env.readyWithin(t, "s1", 60*time.Second) {
		holderLog(t, again, "refus", "fenc", "exiting", "failed")
		t.Errorf("VIOLATION (R13): the next start never served after a graceful stop with an unresolved write")
		return
	}
	t.Logf("OBSERVED restarted and serving; HEAD now g%d holder %s", r.f.headNow(t).Gen, r.f.headNow(t).Holder)
}

func trimTo(s string, n int) string {
	s = strings.TrimSpace(s)
	if len(s) > n {
		return s[:n] + "..."
	}
	return s
}
