package master

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	"github.com/seaweedfs/seaweed-block/core/ops"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func TestSpecRetirementReadsHeadOnlyAfterLeaseAndKeepsTombstone(t *testing.T) {
	logs := &lockedBuffer{}
	h, lc, _, id, now := neverCreatedVolumeLogged(t, false, log.New(logs, "", 0))
	ctx := context.Background()
	if err := h.VolumeDeleteAuthority("v", "retire").Reserve(ctx); err != nil {
		t.Fatal(err)
	}
	h.specDesired = map[string]bool{}
	var reads atomic.Int32
	headState := "absent"
	h.cfg.LayoutReadHead = func(context.Context, lifecycle.VolumeSpec) (layout.Head, error) {
		reads.Add(1)
		if headState == "absent" {
			return layout.Head{}, layout.ErrHeadAbsent
		}
		return layout.Head{State: headState}, nil
	}
	if err := h.ReconcileDeletedSpecVolumes(ctx); err != nil {
		t.Fatal(err)
	}
	if reads.Load() != 0 {
		t.Fatal("HEAD read before no-live-lease check passed")
	}
	if !slices.Contains(h.volumesServedBy("node-a"), "v") {
		t.Fatal("live creating lease no longer holds work")
	}
	// A late creating holder filled the formerly absent HEAD before its
	// lease ended. Only a new post-barrier read may decide retirement.
	headState = layout.StateLive
	now.Add(int64(2 * time.Minute))
	if err := h.ReconcileDeletedSpecVolumes(ctx); err != nil {
		t.Fatal(err)
	}
	if reads.Load() != 1 {
		t.Fatalf("fresh post-barrier reads=%d", reads.Load())
	}
	if _, ok := h.Lifecycle().Volumes.GetVolume("v"); !ok {
		t.Fatal("retired from stale absent HEAD")
	}
	headState = "absent"
	if err := h.ReconcileDeletedSpecVolumes(ctx); err != nil {
		t.Fatal(err)
	}
	if _, ok := h.Lifecycle().Volumes.GetVolume("v"); ok {
		t.Fatal("retired volume record remains")
	}
	if _, ok := h.Lifecycle().Placements.GetPlacement("v"); ok {
		t.Fatal("retired placement remains")
	}
	if _, ok := h.Publisher().VolumeAuthorityLine("v"); ok {
		t.Fatal("retired authority line remains")
	}
	if _, ok, err := h.Lifecycle().WorkspaceBindings.Get("v"); err != nil || ok {
		t.Fatalf("retired binding: %t %v", ok, err)
	}
	if !h.Lifecycle().Deletions.CommittedSnapshot("v") {
		t.Fatal("tombstone removed")
	}
	if _, err := lc.CreateVolume(ctx, &control.CreateVolumeRequest{VolumeId: "v", SizeBytes: 1 << 20, ReplicationFactor: 1}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("recreate after retirement: %v", err)
	}
	if err := h.ReconcileDeletedSpecVolumes(ctx); err != nil {
		t.Fatal(err)
	}
	if reads.Load() != 2 {
		t.Fatalf("retired volume still causes HEAD reads: %d", reads.Load())
	}
	if err := h.Publisher().NoLiveWorkspaceLease(ctx, "v"); err != nil {
		t.Fatalf("delete cannot resume: %v", err)
	}
	// Each durable step of the delete wrote one line, in order, with the
	// same fields (the line's epoch, read before the reservation; the
	// reservation's request id), and the repeated retirement pass none.
	requireDeleteSteps(t, logs.String(), "v", "retire", id.Epoch,
		deleteStepRecorded+" state=admitted", deleteStepCommitted+" state=committed", deleteStepRetired+" state=retired")
}

// requireDeleteSteps checks that the log holds exactly the given delete steps
// of volume, in order, each with the same fields: volume, request_id, epoch,
// state and a parseable at.
func requireDeleteSteps(t *testing.T, logged, volume, requestID string, epoch uint64, steps ...string) {
	t.Helper()
	var got []string
	for _, l := range strings.Split(logged, "\n") {
		if _, rest, ok := strings.Cut(l, "blockmaster: delete step="); ok {
			got = append(got, rest)
		}
	}
	if len(got) != len(steps) {
		t.Fatalf("delete step lines %d, want %d:\n%s", len(got), len(steps), strings.Join(got, "\n"))
	}
	for i, step := range steps {
		name, state, _ := strings.Cut(step, " ")
		want := fmt.Sprintf("%s volume=%q request_id=%q epoch=%d %s at=", name, volume, requestID, epoch, state)
		if !strings.HasPrefix(got[i], want) {
			t.Fatalf("delete step %d: %q, want the prefix %q", i+1, got[i], want)
		}
		if _, err := time.Parse(time.RFC3339Nano, strings.TrimPrefix(got[i], want)); err != nil {
			t.Fatalf("delete step %d: at: %v", i+1, err)
		}
	}
}

func TestSpecRetirementRequiresDeletedOrAbsentAndReadableHead(t *testing.T) {
	for _, state := range []string{"live", "deleting", "deleted", "absent", "unread"} {
		t.Run(state, func(t *testing.T) {
			h, _, _, _, now := neverCreatedVolume(t, false)
			ctx := context.Background()
			if err := h.VolumeDeleteAuthority("v", "retire").Reserve(ctx); err != nil {
				t.Fatal(err)
			}
			now.Add(int64(2 * time.Minute))
			h.specDesired = map[string]bool{}
			h.cfg.LayoutReadHead = func(context.Context, lifecycle.VolumeSpec) (layout.Head, error) {
				switch state {
				case "absent":
					return layout.Head{}, layout.ErrHeadAbsent
				case "unread":
					return layout.Head{}, errors.New("remote unavailable")
				case "live":
					return layout.Head{}, nil
				}
				return layout.Head{State: state}, nil
			}
			if _, err := h.nodes.attach("v", "node-a"); err != nil {
				t.Fatal(err)
			}
			if err := h.ReconcileDeletedSpecVolumes(ctx); err != nil {
				t.Fatal(err)
			}
			_, kept := h.Lifecycle().Volumes.GetVolume("v")
			wantKept := state != "deleted" && state != "absent"
			if kept != wantKept {
				t.Fatalf("state=%s record kept=%t want=%t", state, kept, wantKept)
			}
			if _, attached := h.nodes.vols["v"]; attached != wantKept {
				t.Fatalf("state=%s node record kept=%t want=%t", state, attached, wantKept)
			}
			if state == "deleting" {
				v := h.observationVolume("v", lifecycle.VolumeRecord{}, lifecycle.PlacementIntent{})
				if v.Status != ops.ObservationStatusDeleting || clusterStatus([]ops.VolumeEvidence{v}, nil) != ops.ObservationStatusOK {
					t.Fatalf("deleting degrades cluster: %+v", v)
				}
				if slices.Contains(h.volumesServedBy("node-a"), "v") {
					t.Fatal("deleting with expired lease still holds work")
				}
			}
			if !h.Lifecycle().Deletions.CommittedSnapshot("v") {
				t.Fatal("retirement discarded tombstone")
			}
		})
	}
}

func TestSpecRetirementDoesNotUseAbsentHeadWithoutReservation(t *testing.T) {
	h, _, _, _, now := neverCreatedVolume(t, false)
	now.Add(int64(2 * time.Minute))
	h.specDesired = map[string]bool{}
	reads := 0
	h.cfg.LayoutReadHead = func(context.Context, lifecycle.VolumeSpec) (layout.Head, error) {
		reads++
		return layout.Head{}, layout.ErrHeadAbsent
	}
	if err := h.ReconcileDeletedSpecVolumes(context.Background()); err != nil {
		t.Fatal(err)
	}
	if reads != 0 {
		t.Fatalf("unreserved volume read for retirement: %d", reads)
	}
	if _, ok := h.Lifecycle().Volumes.GetVolume("v"); !ok {
		t.Fatal("unreserved absent HEAD caused retirement")
	}
}

// Stop precisely after durable authority retirement and before deleting the
// lifecycle tail; a distinct Host must reconstruct the permanent exclusion.
func TestSpecRetirementFreshHostFinishesHalfRetiredTail(t *testing.T) {
	if !retirementWorkerChild(t) {
		return
	}
	if runtime.GOOS == "windows" {
		t.Skip("Linux lifecycle/authority directory fsync durability witness")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	root := t.TempDir()
	authorityDir := filepath.Join(root, "authority")
	lifecycleDir := filepath.Join(root, "lifecycle")
	disk, err := authority.NewFileAuthorityStore(authorityDir)
	if err != nil {
		t.Fatal(err)
	}
	endpoints := map[string][2]string{
		"gone": {"127.0.0.1:9201", "127.0.0.1:9202"},
		"live": {"127.0.0.1:9211", "127.0.0.1:9212"},
	}
	for _, id := range []string{"gone", "live"} {
		if err := disk.Put(authority.DurableRecord{VolumeID: id, ReplicaID: "r1", Epoch: 1, EndpointVersion: 1, WriteSeq: 1, DataAddr: endpoints[id][0], CtrlAddr: endpoints[id][1]}); err != nil {
			t.Fatal(err)
		}
	}
	if err := disk.Close(); err != nil {
		t.Fatal(err)
	}
	cfg := Config{Listen: "127.0.0.1:0", AuthorityStoreDir: authorityDir, LifecycleStoreDir: lifecycleDir, WorkspaceRPC: true,
		WorkspaceHeadReader: func(context.Context, string) (authority.WorkspaceHead, error) {
			return authority.WorkspaceHead{}, authority.ErrWorkspaceHeadUnclaimed
		},
	}
	first, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	first.Start() // no retirement reader during fixture preparation
	firstClosed := false
	t.Cleanup(func() {
		if !firstClosed {
			closeTestMaster(t, first)
		}
	})
	for _, id := range []string{"gone", "live"} {
		if _, err := first.Lifecycle().Volumes.CreateVolume(lifecycle.VolumeSpec{VolumeID: id, SizeBytes: 1 << 20, ReplicationFactor: 1}); err != nil {
			t.Fatal(err)
		}
		if _, err := first.Lifecycle().Placements.ApplyPlan(lifecycle.PlacementPlan{VolumeID: id, DesiredRF: 1, Candidates: []lifecycle.PlacementCandidate{{VolumeID: id, ServerID: "node-a", ReplicaID: "r1", Source: lifecycle.PlacementSourceExistingReplica}}}); err != nil {
			t.Fatal(err)
		}
		if err := first.Lifecycle().WorkspaceBindings.Register(lifecycle.WorkspaceBinding{VolumeID: id, ServerID: "node-a", DataAddr: endpoints[id][0], CtrlAddr: endpoints[id][1]}); err != nil {
			t.Fatal(err)
		}
	}
	liveRecord, _ := first.Lifecycle().Volumes.GetVolume("live")
	liveBinding, _, err := first.Lifecycle().WorkspaceBindings.Get("live")
	if err != nil {
		t.Fatal(err)
	}
	liveLine, _ := first.Publisher().VolumeAuthorityLine("live")
	if _, err := first.Lifecycle().Deletions.Admit("gone", "retire"); err != nil {
		t.Fatal(err)
	}
	if _, err := first.Lifecycle().Deletions.Commit("gone", "retire"); err != nil {
		t.Fatal(err)
	}
	if err := first.Publisher().ReserveWorkspaceDeletion(ctx, "gone", nil); err != nil {
		t.Fatal(err)
	}
	if err := first.Publisher().RetireDeletedWorkspace(ctx, "gone"); err != nil {
		t.Fatal(err)
	}
	if _, ok := first.Publisher().VolumeAuthorityLine("gone"); ok {
		t.Fatal("authority prefix did not finish")
	}
	closeTestMaster(t, first)
	firstClosed = true
	// Hold the first post-start read until recovery and RPC exclusions are checked.
	entered, release := make(chan struct{}, 1), make(chan struct{})
	releaseRead := sync.OnceFunc(func() { close(release) })
	cfg.LayoutReadHead = func(readCtx context.Context, spec lifecycle.VolumeSpec) (layout.Head, error) {
		if spec.VolumeID != "gone" {
			t.Errorf("read unreserved live HEAD %s", spec.VolumeID)
		}
		select {
		case entered <- struct{}{}:
		case <-readCtx.Done():
			return layout.Head{}, readCtx.Err()
		}
		select {
		case <-release:
			return layout.Head{State: layout.StateDeleted}, nil
		case <-readCtx.Done():
			return layout.Head{}, readCtx.Err()
		}
	}
	fresh, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	fresh.specDesired = map[string]bool{"live": true}
	t.Cleanup(func() { closeTestMaster(t, fresh) })
	t.Cleanup(releaseRead)
	// Tombstone recovery happens in New, before any serving/reconcile.
	if _, ok := fresh.Publisher().VolumeAuthorityLine("gone"); ok {
		t.Fatal("fresh Host restored removed authority")
	}
	if !fresh.Lifecycle().Deletions.CommittedSnapshot("gone") {
		t.Fatal("fresh Host lost reservation")
	}
	if err := fresh.Publisher().NoLiveWorkspaceLease(ctx, "gone"); err != nil {
		t.Fatalf("Publisher did not reconstruct committed tombstone: %v", err)
	}
	for _, id := range []string{"gone", "live"} {
		if _, ok := fresh.Lifecycle().Volumes.GetVolume(id); !ok {
			t.Fatalf("tail %s missing before reconcile", id)
		}
		if _, ok := fresh.Lifecycle().Placements.GetPlacement(id); !ok {
			t.Fatalf("placement %s missing before reconcile", id)
		}
		if _, ok, err := fresh.Lifecycle().WorkspaceBindings.Get(id); err != nil || !ok {
			t.Fatalf("binding %s missing before reconcile: %v", id, err)
		}
	}
	fresh.Start()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("fresh worker did not enter the gated HEAD read")
	}
	conn, err := grpc.NewClient(fresh.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	lc := control.NewLifecycleServiceClient(conn)
	ws := control.NewWorkspaceServiceClient(conn)
	assertExcluded := func() {
		t.Helper()
		if _, err := lc.CreateVolume(ctx, &control.CreateVolumeRequest{VolumeId: "gone", SizeBytes: 1 << 20, ReplicationFactor: 1}); status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("recreate admitted after restart: %v", err)
		}
		if _, err := ws.RenewWorkspaceLease(ctx, &control.WorkspaceIdentity{VolumeId: "gone", ReplicaId: "r1", Epoch: 1, ServerId: "node-a"}); err == nil {
			t.Fatal("regrant admitted after restart")
		}
	}
	assertExcluded()
	releaseRead()
	for i := 0; i < 2; i++ {
		if err := fresh.ReconcileDeletedSpecVolumes(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if _, ok := fresh.Lifecycle().Volumes.GetVolume("gone"); ok {
		t.Fatal("record tail not retired")
	}
	if _, ok := fresh.Lifecycle().Placements.GetPlacement("gone"); ok {
		t.Fatal("placement tail not retired")
	}
	if _, ok, err := fresh.Lifecycle().WorkspaceBindings.Get("gone"); ok || err != nil {
		t.Fatalf("binding tail: %t %v", ok, err)
	}
	assertExcluded()
	if !fresh.Lifecycle().Deletions.CommittedSnapshot("gone") {
		t.Fatal("reconcile removed tombstone")
	}
	gotRecord, ok := fresh.Lifecycle().Volumes.GetVolume("live")
	if !ok || !reflect.DeepEqual(gotRecord, liveRecord) {
		t.Fatal("unrelated volume record changed")
	}
	gotBinding, ok, err := fresh.Lifecycle().WorkspaceBindings.Get("live")
	if err != nil || !ok || !reflect.DeepEqual(gotBinding, liveBinding) {
		t.Fatal("unrelated binding changed")
	}
	gotLine, ok := fresh.Publisher().VolumeAuthorityLine("live")
	if !ok || !reflect.DeepEqual(gotLine, liveLine) {
		t.Fatal("unrelated authority changed")
	}
	if !slices.Contains(fresh.volumesServedBy("node-a"), "live") {
		t.Fatal("unrelated live work disappeared from host census")
	}
}

// A pacing clock is supplied only to the background-scan implementation;
// authority's lease clock and all proof guards remain the production ones.
func retirementScanHost(t *testing.T, ids ...string) (*Host, string) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("Linux lifecycle directory fsync")
	}
	root := t.TempDir()
	h, err := New(Config{Listen: "127.0.0.1:0", AuthorityStoreDir: filepath.Join(root, "authority"), LifecycleStoreDir: filepath.Join(root, "lifecycle")})
	if err != nil {
		t.Fatal(err)
	}
	h.Start()
	t.Cleanup(func() { closeTestMaster(t, h) })
	for _, id := range ids {
		if _, err := h.Lifecycle().Volumes.CreateVolume(lifecycle.VolumeSpec{VolumeID: id, SizeBytes: 1 << 20, ReplicationFactor: 1}); err != nil {
			t.Fatal(err)
		}
		if _, err := h.Lifecycle().Deletions.Admit(id, "delete-"+id); err != nil {
			t.Fatal(err)
		}
		if _, err := h.Lifecycle().Deletions.Commit(id, "delete-"+id); err != nil {
			t.Fatal(err)
		}
		if err := h.Publisher().ReserveWorkspaceDeletion(t.Context(), id, nil); err != nil {
			t.Fatal(err)
		}
	}
	return h, root
}
func TestSpecRetirementBackgroundBoundsReadsAndCachesTerminalProof(t *testing.T) {
	h, _ := retirementScanHost(t, "a", "b", "c")
	h.specDesired = map[string]bool{"a": true, "b": true, "c": true}
	reads := map[string]int{}
	h.cfg.LayoutReadHead = func(_ context.Context, v lifecycle.VolumeSpec) (layout.Head, error) {
		reads[v.VolumeID]++
		switch v.VolumeID {
		case "a":
			return layout.Head{State: layout.StateDeleted}, nil
		case "b":
			return layout.Head{State: layout.StateDeleting}, nil
		default:
			return layout.Head{}, errors.New("slow/unavailable filer")
		}
	}
	if _, err := h.RunLifecycleProductTick(); err != nil {
		t.Fatal(err)
	}
	if reads["a"]+reads["b"]+reads["c"] != 0 {
		t.Fatalf("product tick performed retirement I/O: %v", reads)
	}
	at := time.Now()
	tick := func(now time.Time) {
		t.Helper()
		before := reads["a"] + reads["b"] + reads["c"]
		if err := h.reconcileDeletedSpecVolumes(t.Context(), true, now); err != nil {
			t.Fatal(err)
		}
		after := reads["a"] + reads["b"] + reads["c"]
		if after-before > 3 {
			t.Fatalf("one background pass made %d remote reads", after-before)
		}
	}
	tick(at) // one pass must visit every due record, not one record per pass
	if reads["a"] != 1 || reads["b"] != 1 || reads["c"] != 1 {
		t.Fatalf("scan starved a volume: %v", reads)
	}
	for i := 0; i < 100; i++ {
		tick(at.Add(time.Millisecond))
	}
	if reads["a"] != 1 || reads["b"] != 1 || reads["c"] != 1 {
		t.Fatalf("no-progress/error volumes polled on every tick: %v", reads)
	}
	later := at.Add(h.cfg.Freshness.EffectiveFreshnessWindow())
	tick(later)
	if reads["a"] != 1 || reads["b"] != 2 || reads["c"] != 2 {
		t.Fatalf("terminal proof repolled or due retry starved: %v", reads)
	}
	if _, ok := h.Lifecycle().Volumes.GetVolume("a"); !ok {
		t.Fatal("in-spec terminal metadata retired")
	}
	// Pacing memory cannot retain externally removed records as history.
	if err := h.Lifecycle().Volumes.DeleteVolume("c"); err != nil {
		t.Fatal(err)
	}
	tick(later)
	if _, ok := h.retirementNext["c"]; ok {
		t.Fatal("retry schedule retains removed record")
	}
	if err := h.Lifecycle().Volumes.DeleteVolume("a"); err != nil {
		t.Fatal(err)
	}
	tick(later)
	if _, ok := h.noWork.Load("a"); ok {
		t.Fatal("terminal cache retains removed record")
	}

}
func TestSpecRetirementLocalFailureDoesNotStopOtherVolumesOrProductTick(t *testing.T) {
	h, root := retirementScanHost(t, "a", "b")
	h.specDesired = map[string]bool{}
	reads := map[string]int{}
	h.cfg.LayoutReadHead = func(_ context.Context, v lifecycle.VolumeSpec) (layout.Head, error) {
		reads[v.VolumeID]++
		return layout.Head{State: layout.StateDeleted}, nil
	}
	if _, err := h.Lifecycle().Placements.ApplyPlan(lifecycle.PlacementPlan{VolumeID: "a", DesiredRF: 1, Candidates: []lifecycle.PlacementCandidate{{VolumeID: "a", ServerID: "node-a", ReplicaID: "r1", Source: lifecycle.PlacementSourceExistingReplica}}}); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "lifecycle", "placements", "a.json")
	backup := path + ".saved"
	if err := os.Rename(path, backup); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	blocker := filepath.Join(path, "blocker")
	if err := os.WriteFile(blocker, []byte("inject nonempty directory removal error"), 0600); err != nil {
		t.Fatal(err)
	}
	restore := func() {
		t.Helper()
		if err := os.Remove(blocker); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(backup, path); err != nil {
			t.Fatal(err)
		}
	}
	// A local retirement fault must neither abort the full startup sweep nor
	// become the return value of the unrelated assignment/probe product tick.
	if err := h.ReconcileDeletedSpecVolumes(t.Context()); err != nil {
		t.Fatalf("one local fault aborted sweep: %v", err)
	}
	if _, ok := h.Lifecycle().Volumes.GetVolume("a"); !ok {
		t.Fatal("failed removal hid retry record")
	}
	if _, ok := h.Lifecycle().Volumes.GetVolume("b"); ok {
		t.Fatal("one fault prevented unrelated retirement")
	}
	if _, err := h.RunLifecycleProductTick(); err != nil {
		t.Fatalf("one local fault stopped product work: %v", err)
	}
	if reads["a"] != 1 {
		t.Fatal("failed local removal re-read terminal HEAD")
	}
	restore()
	if err := h.reconcileDeletedSpecVolumes(t.Context(), true, time.Now().Add(h.cfg.Freshness.EffectiveFreshnessWindow())); err != nil {
		t.Fatal(err)
	}
	if _, ok := h.Lifecycle().Volumes.GetVolume("a"); ok {
		t.Fatal("due local retry did not complete")
	}
	if reads["a"] != 2 {
		t.Fatalf("retirement retry must take a new post-lease HEAD proof: %v", reads)
	}
}

// Retiring a host must refresh a missing disposable proof on demand, without
// waiting for a product tick or retiring unrelated volume metadata.
func TestRetireHostRefreshesDeletedWorkProof(t *testing.T) {
	for _, state := range []string{"deleting", "deleted", "absent", "live", "unread", "timeout", "partial"} {
		t.Run(state, func(t *testing.T) {
			h, _ := retirementScanHost(t, "gone", "other")
			if _, err := h.Lifecycle().Nodes.RegisterNode(lifecycle.NodeRegistration{ServerID: "node-a", Addr: "127.0.0.1:9200"}); err != nil {
				t.Fatal(err)
			}
			if _, err := h.Lifecycle().Placements.ApplyPlan(lifecycle.PlacementPlan{VolumeID: "gone", DesiredRF: 1, Candidates: []lifecycle.PlacementCandidate{{VolumeID: "gone", ServerID: "node-a", ReplicaID: "r1", Source: lifecycle.PlacementSourceExistingReplica}}}); err != nil {
				t.Fatal(err)
			}
			var reads atomic.Int32
			h.cfg.LayoutReadHead = func(readCtx context.Context, spec lifecycle.VolumeSpec) (layout.Head, error) {
				if spec.VolumeID != "gone" {
					t.Errorf("read unrelated volume %s", spec.VolumeID)
				}
				reads.Add(1)
				if !h.workspaceMu.TryLock() {
					t.Error("HEAD read held workspaceMu")
				} else {
					h.workspaceMu.Unlock()
				}
				switch state {
				case "absent":
					return layout.Head{}, layout.ErrHeadAbsent
				case "unread":
					return layout.Head{}, errors.New("unavailable")
				case "timeout":
					<-readCtx.Done()
					return layout.Head{State: layout.StateDeleted}, nil
				}
				return layout.Head{State: state}, nil
			}

			if state == "partial" {
				cfg := h.cfg
				closeTestMaster(t, h)
				if err := os.WriteFile(filepath.Join(cfg.AuthorityStoreDir, "broken.v3auth.json"), []byte("not JSON"), 0600); err != nil {
					t.Fatal(err)
				}
				fresh, err := New(cfg)
				if err != nil {
					t.Fatal(err)
				}
				h = fresh
				h.Start()
				t.Cleanup(func() { closeTestMaster(t, fresh) })
				if len(h.Publisher().LoadErrors()) == 0 {
					t.Fatal("partial-load fixture skipped no record")
				}
			}
			conn, err := grpc.NewClient(h.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			_, err = control.NewLifecycleServiceClient(conn).RetireHost(t.Context(), &control.RetireHostRequest{ServerId: "node-a", Confirm: "node-a"})
			wantRetired := state == "deleting" || state == "deleted" || state == "absent"
			if (err == nil) != wantRetired {
				t.Fatalf("retire state %s: %v", state, err)
			}
			wantReads := int32(1)
			if state == "partial" {
				wantReads = 0
			}
			if reads.Load() != wantReads {
				t.Fatalf("HEAD reads=%d want%d", reads.Load(), wantReads)
			}
			if _, ok := h.Lifecycle().Volumes.GetVolume("gone"); !ok {
				t.Fatal("retire-host removed volume metadata")
			}
			if _, ok := h.Lifecycle().Volumes.GetVolume("other"); !ok {
				t.Fatal("retire-host removed unrelated work")
			}
			if !h.Lifecycle().Deletions.CommittedSnapshot("gone") {
				t.Fatal("retire-host removed tombstone")
			}
		})
	}
}

func TestRetireHostDoesNotReadHeadBeforeCreatingLeaseEnds(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Linux lifecycle directory fsync")
	}
	h, lc, _, _, now := neverCreatedVolume(t, false)
	if err := h.VolumeDeleteAuthority("v", "retire-live").Reserve(t.Context()); err != nil {
		t.Fatal(err)
	}
	var reads atomic.Int32
	h.cfg.LayoutReadHead = func(context.Context, lifecycle.VolumeSpec) (layout.Head, error) {
		reads.Add(1)
		return layout.Head{State: layout.StateDeleted}, nil
	}
	req := &control.RetireHostRequest{ServerId: "node-a", Confirm: "node-a"}
	// A cached entry alone cannot override the locked live-lease guard.
	h.noWork.Store("v", layout.StateDeleted)
	if _, err := lc.RetireHost(t.Context(), req); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("retire with live creating lease: %v", err)
	}
	if reads.Load() != 0 {
		t.Fatal("read HEAD before no-live-lease proof")
	}
	h.noWork.Delete("v")
	now.Add(int64(2 * time.Minute))
	if _, err := lc.RetireHost(t.Context(), req); err != nil {
		t.Fatalf("retire after lease and deleted proof: %v", err)
	}
	if reads.Load() != 1 {
		t.Fatalf("HEAD reads=%d want1", reads.Load())
	}
}

func TestRetireHostDeletionProofKeepsSecondLiveVolume(t *testing.T) {
	h, _ := retirementScanHost(t, "gone")
	if _, err := h.Lifecycle().Volumes.CreateVolume(lifecycle.VolumeSpec{VolumeID: "live", SizeBytes: 1 << 20, ReplicationFactor: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.Lifecycle().Nodes.RegisterNode(lifecycle.NodeRegistration{ServerID: "node-a", Addr: "127.0.0.1:9200"}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"gone", "live"} {
		if _, err := h.Lifecycle().Placements.ApplyPlan(lifecycle.PlacementPlan{VolumeID: id, DesiredRF: 1, Candidates: []lifecycle.PlacementCandidate{{VolumeID: id, ServerID: "node-a", ReplicaID: "r1", Source: lifecycle.PlacementSourceExistingReplica}}}); err != nil {
			t.Fatal(err)
		}
	}
	h.cfg.LayoutReadHead = func(_ context.Context, spec lifecycle.VolumeSpec) (layout.Head, error) {
		if spec.VolumeID != "gone" {
			t.Errorf("read unreserved volume %s", spec.VolumeID)
		}
		return layout.Head{State: layout.StateDeleted}, nil
	}
	conn, err := grpc.NewClient(h.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_, err = control.NewLifecycleServiceClient(conn).RetireHost(t.Context(), &control.RetireHostRequest{ServerId: "node-a", Confirm: "node-a"})
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "volumes live;") || strings.Contains(err.Error(), "gone") {
		t.Fatalf("retire with second live volume: %v", err)
	}
	// Even a stale/invalid cache entry cannot hide an unreserved volume.
	h.noWork.Store("live", layout.StateDeleted)
	_, err = control.NewLifecycleServiceClient(conn).RetireHost(t.Context(), &control.RetireHostRequest{ServerId: "node-a", Confirm: "node-a"})
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "volumes live;") {
		t.Fatalf("cache bypassed reservation recheck: %v", err)
	}
}

// A retirement pass must not use the serving catalog reader, even on failure.
func TestSpecRetirementUsesItsDedicatedReader(t *testing.T) {
	h, _ := retirementScanHost(t, "gone")
	h.specDesired = map[string]bool{"gone": true}
	servingReads, retirementReads := 0, 0
	h.cfg.LayoutReadHead = func(context.Context, lifecycle.VolumeSpec) (layout.Head, error) {
		servingReads++
		return layout.Head{}, errors.New("serving reader must stay untouched")
	}
	h.cfg.LayoutRetirementReadHead = func(ctx context.Context, _ lifecycle.VolumeSpec) (layout.Head, error) {
		retirementReads++
		if _, ok := ctx.Deadline(); !ok {
			t.Error("retirement read has no per-call deadline")
		}
		return layout.Head{}, errors.New("outage on retirement connection")
	}
	if err := h.ReconcileDeletedSpecVolumes(t.Context()); err != nil {
		t.Fatal(err)
	}
	if retirementReads != 1 || servingReads != 0 {
		t.Fatalf("reads: retirement=%d serving=%d", retirementReads, servingReads)
	}
}
