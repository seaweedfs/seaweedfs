package chunkstore

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// syncRuleFiler is a filer with storage rules: the longest prefix of the
// asked path that has a rule says whether the store syncs. Asked for the
// placement only, it answers from its rules; old does not know that word and
// makes an assignment, which a full store refuses.
type syncRuleFiler struct {
	conditionalProbeServer
	rm       sync.Mutex
	rules    map[string]bool
	full     bool
	old      bool
	hold     chan struct{} // the answer comes once this is closed
	answered int
	kept     uint64 // bytes an older filer's master keeps free for its assignments
	fails    error
	says     string // an answer that carries an error
	once     func() // runs after the next answer was decided
	asked    []string
	assign   int    // assignments made at the master
	writes   int    // writes of a record that arrived
	lose     func() // the next write of a record gets no answer; this runs then
	lands    bool   // that write is applied all the same
}

func (f *syncRuleFiler) recordWrite(dir string) {
	f.rm.Lock()
	defer f.rm.Unlock()
	if dir == "/blocks/names" {
		f.writes++
	}
}

func (f *syncRuleFiler) CreateEntry(ctx context.Context, r *filerpb.CreateEntryRequest) (*filerpb.CreateEntryResponse, error) {
	f.recordWrite(r.Directory)
	return f.conditionalProbeServer.CreateEntry(ctx, r)
}

func (f *syncRuleFiler) UpdateEntry(ctx context.Context, r *filerpb.UpdateEntryRequest) (*filerpb.UpdateEntryResponse, error) {
	f.recordWrite(r.Directory)
	f.rm.Lock()
	lose := f.lose
	if lose != nil && r.Directory == "/blocks/names" {
		f.lose = nil
		lose()
		lands := f.lands
		f.rm.Unlock()
		if lands {
			if _, err := f.conditionalProbeServer.UpdateEntry(ctx, r); err != nil {
				return nil, err
			}
		}
		return nil, status.Error(codes.Unavailable, "no answer")
	}
	f.rm.Unlock()
	return f.conditionalProbeServer.UpdateEntry(ctx, r)
}

func (f *syncRuleFiler) AssignVolume(ctx context.Context, r *filerpb.AssignVolumeRequest) (*filerpb.AssignVolumeResponse, error) {
	f.rm.Lock()
	f.asked = append(f.asked, r.Path)
	hold := f.hold
	f.rm.Unlock()
	if hold != nil {
		<-hold
	}
	f.rm.Lock()
	defer f.rm.Unlock()
	f.answered++
	if f.fails != nil || f.says != "" {
		return &filerpb.AssignVolumeResponse{Error: f.says}, f.fails
	}
	on, longest := false, -1
	for p, v := range f.rules {
		if strings.HasPrefix(r.Path, p) && len(p) > longest {
			on, longest = v, len(p)
		}
	}
	if f.once != nil {
		f.once()
		f.once = nil
	}
	if v := metadata.ValueFromIncomingContext(ctx, "weed-placement-only"); !f.old && len(v) == 1 && v[0] == "true" {
		return &filerpb.AssignVolumeResponse{Fsync: on}, nil
	}
	f.assign++
	if f.kept += r.ExpectedDataSize; r.ExpectedDataSize == 0 {
		f.kept += 1 << 20 // the master's own estimate
	}
	if f.full {
		return &filerpb.AssignVolumeResponse{Error: seaweedNoFreeVolumes}, nil
	}
	return &filerpb.AssignVolumeResponse{FileId: "7,01abcdef12", Count: 1, Fsync: on, Location: &filerpb.Location{Url: "127.0.0.1:1"}}, nil
}

// set changes the filer; what it was asked is counted from here.
func (f *syncRuleFiler) set(rules map[string]bool, change func()) {
	f.rm.Lock()
	defer f.rm.Unlock()
	f.rules, f.full, f.old, f.hold, f.fails, f.says, f.once, f.asked, f.assign, f.writes = rules, false, false, nil, nil, "", nil, nil, 0, 0
	f.answered, f.kept = 0, 0
	if change != nil {
		change()
	}
}

func (f *syncRuleFiler) counts() (asked, assigned, writes int) {
	f.rm.Lock()
	defer f.rm.Unlock()
	return len(f.asked), f.assign, f.writes
}

// syncUnknown: the answer of a write that was not sent because the store did
// not say whether it syncs.
func syncUnknown(err error) bool {
	var ce *CatalogError
	return errors.As(err, &ce) && ce.Code == "store_sync_unknown" && ce.Retryable && saysThisTry(err)
}

// saysThisTry: a refusal before the write speaks of this try only; an
// earlier one may have landed.
func saysThisTry(err error) bool {
	return !errors.Is(err, layout.ErrWriteUnknown) && strings.Contains(err.Error(), "this try sent nothing") && !strings.Contains(err.Error(), "nothing was written")
}

var syncEverywhere = map[string]bool{"/blocks": true}

// syncRuleCatalog opens the catalog of a named volume's holder on f.
func syncRuleCatalog(t *testing.T) (*BCatalog, *syncRuleFiler) {
	t.Helper()
	lis := waits.Listen(t)
	f := &syncRuleFiler{conditionalProbeServer: conditionalProbeServer{store: newFakeFiler(), mode: "conditional-chunk-filer"}, rules: syncEverywhere}
	srv := grpc.NewServer()
	filerpb.RegisterSeaweedFilerServer(srv, f)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	_, port, _ := net.SplitHostPort(lis.Addr().String())
	f.masters = []string{startMaster(t, &nodesMaster{filers: []string{"127.0.0.1:8888." + port}})}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cat, client, err := DialBCatalog(ctx, SWFSConfig{FilerGRPC: lis.Addr().String(), AssignPath: "/blocks", RequireStoreSync: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return cat, f
}

// The three writes that give out a volume or the right to it.
var givingWrites = []struct {
	name  string
	ready func(t *testing.T, cat *BCatalog) // the record before the write
	write func(cat *BCatalog) error
}{
	{"create", func(*testing.T, *BCatalog) {}, func(cat *BCatalog) error {
		_, err := cat.CreateNamed(context.Background(), "v1", syncGeo)
		return err
	}},
	{"claim", func(t *testing.T, cat *BCatalog) {
		if _, err := cat.CreateNamed(context.Background(), "v1", syncGeo); err != nil {
			t.Fatal(err)
		}
	}, func(cat *BCatalog) error { return syncClaim(cat, "srv-a", "k-a") }},
	{"restore", func(t *testing.T, cat *BCatalog) {
		if _, err := cat.CreateNamed(context.Background(), "v1", syncGeo); err != nil {
			t.Fatal(err)
		}
		if err := syncClaim(cat, "srv-a", "k-a"); err != nil {
			t.Fatal(err)
		}
	}, func(cat *BCatalog) error {
		st, h, err := syncRecord(cat)
		if err != nil {
			return err
		}
		_, err = layout.RunRecover(context.Background(), st, layout.HolderID{Epoch: h.Epoch + 1, Holder: "srv-b", ClaimID: "k-b"})
		return err
	}},
}

var syncGeo = layout.Geometry{SizeBytes: 64 << 20, BlockSize: 4096, ChunkBytes: 4 << 20}

func syncRecord(cat *BCatalog) (*LayoutStore, layout.Head, error) {
	ref, h, err := cat.OpenNamed(context.Background(), "v1")
	if err != nil {
		return nil, h, err
	}
	st, err := cat.Store(ref)
	return st, h, err
}

func syncClaim(cat *BCatalog, host, claim string) error {
	st, h, err := syncRecord(cat)
	if err != nil {
		return err
	}
	_, err = layout.StartAt(context.Background(), st, host, layout.Endpoint{}, layout.LocalRoot{Geometry: syncGeo, ClaimID: claim, Fresh: true, Position: h.Position, CanStartFrom: anyStart}, layout.At{VolumeID: h.VolumeID, Gen: h.Gen})
	return err
}

func recordGen(t *testing.T, cat *BCatalog) uint64 {
	t.Helper()
	_, h, err := syncRecord(cat)
	if errors.Is(err, layout.ErrHeadAbsent) {
		return 0
	}
	if err != nil {
		t.Fatal(err)
	}
	return h.Gen
}

// A create, a claim and a restore on a store that does not sync the path of
// the record are refused, and the record is as it was. With the rule they go.
func TestRecordIsNotGivenOutOnAStoreThatDoesNotSync(t *testing.T) {
	for _, r := range []struct {
		name  string
		rules map[string]bool
		goes  bool
	}{
		{"no rule", nil, false},
		{"a narrower rule turns it off for the names", map[string]bool{"/blocks": true, "/blocks/names": false}, false},
		{"a narrower rule turns it off for this record", map[string]bool{"/blocks": true, "/blocks/names/v1": false}, false},
		{"the rule", syncEverywhere, true},
	} {
		for _, w := range givingWrites {
			t.Run(r.name+"/"+w.name, func(t *testing.T) {
				cat, f := syncRuleCatalog(t)
				w.ready(t, cat)
				before := recordGen(t, cat)
				f.set(r.rules, nil)
				err := w.write(cat)
				after := recordGen(t, cat)
				if r.goes {
					if err != nil || after != before+1 {
						t.Fatalf("with the rule: %v, generation %d after %d; want one accepted write", err, after, before)
					}
					return
				}
				if !errors.Is(err, storage.ErrChunkStoreNotSynced) || !strings.Contains(err.Error(), "fs.configure") {
					t.Errorf("answered %v; want store_not_synced with its cure", err)
				}
				if err != nil && !saysThisTry(err) {
					t.Errorf("the refusal does not speak of this try: %v", err)
				}
				if _, _, n := f.counts(); n != 0 || after != before {
					t.Errorf("%d writes of the record were sent, generation %d to %d; want none", n, before, after)
				}
			})
		}
	}
}

// The question needs no room and no master: a full store answers it, with
// the rule and without. A filer that does not know the word (4.57) makes an
// assignment: with room its answer counts and the file id is not used; full,
// it cannot answer.
func TestAFullStoreSaysWhetherItSyncs(t *testing.T) {
	for _, c := range []struct {
		name  string
		rules map[string]bool
		full  bool
		old   bool
		want  func(error) bool
		moves uint64
	}{
		{"with the rule", syncEverywhere, true, false, func(err error) bool { return err == nil }, 1},
		{"without the rule", nil, true, false, func(err error) bool { return errors.Is(err, storage.ErrChunkStoreNotSynced) }, 0},
		{"an older filer", syncEverywhere, true, true, syncUnknown, 0},
		{"an older filer with room", syncEverywhere, false, true, func(err error) bool { return err == nil }, 1},
	} {
		for _, w := range givingWrites {
			t.Run(c.name+"/"+w.name, func(t *testing.T) {
				cat, f := syncRuleCatalog(t)
				w.ready(t, cat)
				before := recordGen(t, cat)
				f.set(c.rules, func() { f.full, f.old = c.full, c.old })
				err := w.write(cat)
				asked, assigned, writes := f.counts()
				if after := recordGen(t, cat); !c.want(err) || after != before+c.moves || uint64(writes) != c.moves {
					t.Fatalf("answered %v, generation %d after %d, %d writes sent", err, after, before, writes)
				}
				if asked != 1 || (assigned != 0) != c.old {
					t.Fatalf("the filer was asked %d times and made %d assignments; want one question that needs no room", asked, assigned)
				}
				if f.kept > 1 {
					t.Fatalf("the question keeps %d bytes of the store for a file that is never written", f.kept)
				}
			})
		}
	}
}

// No clear yes, no write: the answer says so and that it can be tried again,
// and the same write goes once the store answers.
func TestRecordIsNotGivenOutWithoutAnAnswer(t *testing.T) {
	for _, c := range []struct {
		name string
		set  func(f *syncRuleFiler)
	}{
		{"the question fails", func(f *syncRuleFiler) { f.fails = status.Error(codes.Unavailable, "lost") }},
		{"the answer is an error", func(f *syncRuleFiler) { f.says = "assign volume: no such rule" }},
		{"the answer comes too late", func(f *syncRuleFiler) { f.hold = make(chan struct{}) }},
	} {
		for _, w := range givingWrites {
			t.Run(c.name+"/"+w.name, func(t *testing.T) {
				t.Parallel()
				cat, f := syncRuleCatalog(t)
				w.ready(t, cat)
				before := recordGen(t, cat)
				f.set(syncEverywhere, func() { c.set(f) })
				started := time.Now()
				err := w.write(cat)
				took := time.Since(started)
				if _, _, n := f.counts(); !syncUnknown(err) || n != 0 || recordGen(t, cat) != before {
					t.Fatalf("answered %v, %d writes sent, generation %d after %d; want store_sync_unknown and no write", err, n, recordGen(t, cat), before)
				}
				f.rm.Lock()
				hold := f.hold
				f.rm.Unlock()
				if hold != nil {
					if took < 4*time.Second || took > 15*time.Second {
						t.Fatalf("the question was given %v; want 5s", took)
					}
					close(hold) // the "yes" comes now
					ctx, cancel := waits.Deadline(t, context.Background(), 20*time.Second)
					defer cancel()
					if err := waits.Poll(ctx, "the late answer", 5*time.Millisecond, func(context.Context) (bool, error) {
						f.rm.Lock()
						defer f.rm.Unlock()
						return f.answered == 1, nil
					}); err != nil {
						t.Fatal(err)
					}
					if err := waits.Absent(ctx, "a write of the record after the late answer", 200*time.Millisecond, func() bool {
						_, _, n := f.counts()
						return n != 0
					}); err != nil || recordGen(t, cat) != before {
						t.Fatalf("after the late answer: %v, generation %d", err, recordGen(t, cat))
					}
				}
				f.set(syncEverywhere, nil)
				if err := w.write(cat); err != nil || recordGen(t, cat) != before+1 {
					t.Fatalf("tried again when the store answers: %v, generation %d after %d", err, recordGen(t, cat), before)
				}
			})
		}
	}
}

// THE PREMISE, shown and not proved: the rule is not taken away while volumes exist. Taken
// away between the answer and the write, the write goes, and the next upload
// finds it.
func TestARuleTakenAwayAfterTheAnswerIsFoundAtTheUpload(t *testing.T) {
	cat, f := syncRuleCatalog(t)
	if _, err := cat.CreateNamed(context.Background(), "v1", syncGeo); err != nil {
		t.Fatal(err)
	}
	f.set(syncEverywhere, func() { f.once = func() { f.rules = nil } })
	err := syncClaim(cat, "srv-a", "k-a")
	if asked, _, _ := f.counts(); err != nil || recordGen(t, cat) != 2 || asked != 1 {
		t.Fatalf("a claim after a yes: %v, generation %d, %d questions; want the claim after one question", err, recordGen(t, cat), asked)
	}
	if _, err := cat.b.Put(context.Background(), []byte("x")); !errors.Is(err, storage.ErrChunkStoreNotSynced) {
		t.Fatalf("the next upload: %v; want store_not_synced", err)
	}
}

// A volume whose claim stands is not asked: on a full store without the rule
// it restarts as before.
func TestAStandingClaimAsksNothingOfTheStore(t *testing.T) {
	cat, f := syncRuleCatalog(t)
	if _, err := cat.CreateNamed(context.Background(), "v1", syncGeo); err != nil {
		t.Fatal(err)
	}
	if err := syncClaim(cat, "srv-a", "k-a"); err != nil {
		t.Fatal(err)
	}
	f.set(nil, func() { f.full = true })
	if err := syncClaim(cat, "srv-a", "k-a"); err != nil {
		t.Fatalf("a restart under its own claim: %v", err)
	}
	if asked, _, _ := f.counts(); asked != 0 {
		t.Fatalf("a restart asked the store %d times", asked)
	}
}

// A create that is run again on a name that is there is refused too: EXISTS
// would promise a record that may not be on a disk.
func TestARepeatedCreateIsNotAnsweredWithoutTheRule(t *testing.T) {
	cat, f := syncRuleCatalog(t)
	if _, err := cat.CreateNamed(context.Background(), "v1", syncGeo); err != nil {
		t.Fatal(err)
	}
	f.set(nil, nil)
	res, err := cat.CreateNamed(context.Background(), "v1", syncGeo)
	if !errors.Is(err, storage.ErrChunkStoreNotSynced) || res.Outcome == NamedExists {
		t.Fatalf("a repeated create without the rule: outcome %q, %v; want store_not_synced", res.Outcome, err)
	}
	if gen := recordGen(t, cat); gen != 1 {
		t.Fatalf("the record moved to generation %d", gen)
	}
}

// A claim whose reply was lost is sent again only after a clear yes. Without
// one nothing is sent, and the first sending stays what it is: its result is
// not known. Once the store says yes, it is settled.
func TestALostClaimIsNotSentAgainWithoutAYes(t *testing.T) {
	for _, c := range []struct {
		name string
		then func(f *syncRuleFiler)
	}{
		{"a no", func(f *syncRuleFiler) { f.rules = nil }},
		{"no answer", func(f *syncRuleFiler) { f.fails = status.Error(codes.Unavailable, "lost") }},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx := context.Background()
			cat, f := syncRuleCatalog(t)
			if _, err := cat.CreateNamed(ctx, "v1", syncGeo); err != nil {
				t.Fatal(err)
			}
			ref, born, err := cat.OpenNamed(ctx, "v1")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(cat.BindVolume(ref, born))
			v, _ := cat.bindings.Load(ref.Dir())
			b := v.(*layout.Binding)
			f.set(syncEverywhere, func() { f.lose = func() { c.then(f) } })
			if err := syncClaim(cat, "srv-a", "k-a"); err == nil {
				t.Fatal("a claim without a reply was answered")
			}
			// The settlement asks before it sends again, more than once.
			wait, cancel := waits.Deadline(t, ctx, 30*time.Second)
			defer cancel()
			if err := waits.Poll(wait, "three questions of the settlement", 10*time.Millisecond, func(context.Context) (bool, error) {
				asked, _, writes := f.counts()
				if writes != 1 || !b.Pending() || b.Lost() != nil {
					return false, fmt.Errorf("%d writes sent, pending %t, lost %v, after %d questions; want the first one only, still not known", writes, b.Pending(), b.Lost(), asked)
				}
				return asked >= 3, nil
			}); err != nil {
				t.Fatal(err)
			}
			f.set(syncEverywhere, nil)
			if err := waits.Poll(wait, "the claim settled after a yes", 10*time.Millisecond, func(context.Context) (bool, error) { return !b.Pending(), nil }); err != nil {
				t.Fatal(err)
			}
			if h, err := b.Head(); err != nil || h.Gen != 2 || h.ClaimID != "k-a" {
				t.Fatalf("settled as generation %d of %q (%v); want this claim at 2", h.Gen, h.ClaimID, err)
			}
		})
	}
}

// The first try of a claim was sent, its answer was lost and the process
// ended. The next start on the same copy, with no clear yes: a claim that
// did not land is not sent; one that landed names this copy, so the start
// goes on as a restart and asks nothing.
func TestTheNextStartAfterALostClaim(t *testing.T) {
	for _, landed := range []bool{false, true} {
		t.Run(map[bool]string{false: "it did not land", true: "it landed"}[landed], func(t *testing.T) {
			cat, f := syncRuleCatalog(t)
			if _, err := cat.CreateNamed(context.Background(), "v1", syncGeo); err != nil {
				t.Fatal(err)
			}
			f.set(syncEverywhere, func() { f.lose, f.lands = func() {}, landed })
			if err := syncClaim(cat, "srv-a", "k-a"); !errors.Is(err, layout.ErrWriteUnknown) {
				t.Fatalf("a claim without a reply: %v; want its result unknown", err)
			}
			f.set(syncEverywhere, func() { f.fails = status.Error(codes.Unavailable, "lost") })
			err := syncClaim(cat, "srv-a", "k-a")
			asked, _, writes := f.counts()
			gen := recordGen(t, cat)
			if landed {
				if err != nil || asked != 0 || writes != 1 || gen != 3 {
					t.Fatalf("a restart: %v, %d questions, %d writes, generation %d; want its one write and no question", err, asked, writes, gen)
				}
				return
			}
			if !syncUnknown(err) || asked != 1 || writes != 0 || gen != 1 {
				t.Fatalf("a claim without a yes: %v, %d questions, %d writes, generation %d; want store_sync_unknown and no write", err, asked, writes, gen)
			}
		})
	}
}

// A start from an image makes a new record too: it asks for that record's
// path before it reads the image or writes an object.
func TestAStartFromAnImageAsksForItsOwnRecord(t *testing.T) {
	cat, f := syncRuleCatalog(t)
	if _, err := cat.CreateNamed(context.Background(), "v1", syncGeo); err != nil {
		t.Fatal(err)
	}
	f.set(map[string]bool{"/blocks": true, "/blocks/names/w": false}, nil)
	if _, err := cat.StartNamedFrom(context.Background(), "w", "v1"); !errors.Is(err, storage.ErrChunkStoreNotSynced) || !saysThisTry(err) {
		t.Fatalf("a start whose record the store does not sync: %v; want store_not_synced", err)
	}
	if asked, _, writes := f.counts(); asked != 1 || writes != 0 {
		t.Fatalf("%d questions and %d writes of a record; want one and none", asked, writes)
	}
	f.set(syncEverywhere, nil)
	if _, err := cat.StartNamedFrom(context.Background(), "w", "v1"); !errors.Is(err, ErrNamedStartSource) {
		t.Fatalf("with the rule: %v; want the start to go on to its source, which is not published", err)
	}
}

// fullRun tells when every answer over a time was "the store is full". Any
// other answer, an upload, a timeout or another failure, begins it anew.
type fullRun struct {
	want  time.Duration
	since time.Time
}

func (r *fullRun) see(err error, at time.Time) bool {
	if !errors.Is(err, storage.ErrChunkRemoteFull) {
		r.since = time.Time{}
		return false
	}
	if r.since.IsZero() {
		r.since = at
	}
	return at.Sub(r.since) >= r.want
}

func TestAStoreIsFullOnlyByFullAnswers(t *testing.T) {
	full := fmt.Errorf("assign: %w", storage.ErrChunkRemoteFull)
	for name, c := range map[string]struct {
		other error
		at    int // the second of the other answer; -1: from there on nothing else
		until int // full from this second on; 0: never
	}{
		"full all the time":       {full, 5, 12},
		"an upload in between":    {nil, 5, 18},
		"a timeout in between":    {context.DeadlineExceeded, 5, 18},
		"a canceled upload":       {context.Canceled, 5, 18},
		"another failure":         {errors.New("connection refused"), 5, 18},
		"full once then timeouts": {context.DeadlineExceeded, -1, 0},
	} {
		r, first, start := fullRun{want: 12 * time.Second}, 0, time.Now()
		for s := 0; s <= 40; s++ {
			err := full
			if s == c.at || c.at < 0 && s > 0 {
				err = c.other
			}
			if r.see(err, start.Add(time.Duration(s)*time.Second)) && first == 0 {
				first = s
			}
		}
		if first != c.until {
			t.Errorf("%s: called full at second %d, want %d", name, first, c.until)
		}
	}
}
