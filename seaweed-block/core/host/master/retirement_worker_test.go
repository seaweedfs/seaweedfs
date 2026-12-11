package master

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Host lifetime and cleanup live in the child: a stuck read or join must fail
// this control rather than hang the package, including on an early assertion.
func retirementWorkerChild(t *testing.T) bool {
	t.Helper()
	if os.Getenv("RETIREMENT_WORKER_CHILD") == t.Name() {
		return true
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^"+regexp.QuoteMeta(t.Name())+"$", "-test.count=1")
	cmd.Env = append(os.Environ(), "RETIREMENT_WORKER_CHILD="+t.Name())
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("bounded retirement child: %v\n%s", err, out)
	}
	return false
}

func TestRetirementWorkerRetriesTimeoutWithoutProductLoopOrRestart(t *testing.T) {
	if !retirementWorkerChild(t) {
		return
	}
	original, _ := retirementScanHost(t, "gone")
	cfg := original.cfg
	closeTestMaster(t, original)
	cfg.Freshness.FreshnessWindow = 20 * time.Millisecond
	logs := &syncBuffer{}
	cfg.Logger = log.New(logs, "", 0)
	var reads atomic.Int32
	cfg.LayoutReadHead = func(readCtx context.Context, _ lifecycle.VolumeSpec) (layout.Head, error) {
		if reads.Add(1) == 1 {
			<-readCtx.Done()
			return layout.Head{}, readCtx.Err()
		}
		return layout.Head{State: layout.StateDeleted}, nil
	}
	h, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeTestMaster(t, h) })
	if err := h.PruneUnusedSpecPlacements(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	h.Start()
	deadline := time.Now().Add(7 * time.Second)
	for time.Now().Before(deadline) {
		if _, exists := h.Lifecycle().Volumes.GetVolume("gone"); !exists {
			closeTestMaster(t, h)
			for _, want := range []string{"eligible=1 reads=1 timeouts=1 retired=0", "eligible=1 reads=1 timeouts=0 retired=1"} {
				if !strings.Contains(logs.String(), want) {
					t.Fatalf("missing pass counters %q in %s", want, logs.String())
				}
			}
			if reads.Load() != 2 {
				t.Fatalf("reads=%d, want timeout then completed retry", reads.Load())
			}
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("record remains after first timeout without product tick or restart; reads=%d", reads.Load())
}

func TestRetirementWorkerServingWithOneHundredSlowHeads(t *testing.T) {
	if !retirementWorkerChild(t) {
		return
	}
	for _, held := range []bool{true, false} {
		t.Run(fmt.Sprintf("held=%t", held), func(t *testing.T) {
			ids := make([]string, 100)
			for i := range ids {
				ids[i] = fmt.Sprintf("gone-%03d", i)
			}
			original, _ := retirementScanHost(t, ids...)
			cfg := original.cfg
			closeTestMaster(t, original)
			entered := make(chan struct{}, 1)
			completed := make(chan string, len(ids))
			logs := &syncBuffer{}
			cfg.Logger = log.New(logs, "", 0)
			var active, maximum atomic.Int32
			cfg.LayoutReadHead = func(ctx context.Context, spec lifecycle.VolumeSpec) (layout.Head, error) {
				n := active.Add(1)
				defer active.Add(-1)
				for old := maximum.Load(); n > old && !maximum.CompareAndSwap(old, n); old = maximum.Load() {
				}
				select {
				case entered <- struct{}{}:
				default:
				}
				if held {
					<-ctx.Done()
					return layout.Head{}, ctx.Err()
				}
				timer := time.NewTimer(100 * time.Millisecond)
				defer timer.Stop()
				select {
				case <-timer.C:
					completed <- spec.VolumeID
					return layout.Head{State: layout.StateDeleted}, nil
				case <-ctx.Done():
					return layout.Head{}, ctx.Err()
				}
			}
			h, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer closeTestMaster(t, h)
			desired := append([]string(nil), ids...) // terminal records remain in spec
			if err := h.PruneUnusedSpecPlacements(t.Context(), desired); err != nil {
				t.Fatal(err)
			}
			started := time.Now()
			h.Start()
			conn, err := grpc.NewClient(h.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			if _, err := control.NewLifecycleServiceClient(conn).FormatLevel(ctx, &control.FormatLevelRequest{}); err != nil {
				t.Fatalf("serving blocked by retirement: %v", err)
			}
			if elapsed := time.Since(started); elapsed >= 2*time.Second {
				t.Fatalf("serving took %s", elapsed)
			}
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("retirement worker did not start")
			}
			done := make(chan error, 1)
			go func() { _, err := h.RunLifecycleProductTick(); done <- err }()
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal("product tick waits for retirement read")
			}
			if !held {
				// Complete the entire ten-second pass: serving early alone would
				// miss a one-read budget or a five-second total cap on the scan.
				passDeadline := time.Now().Add(15 * time.Second)
				want := "eligible=100 reads=100 timeouts=0 retired=0"
				for !strings.Contains(logs.String(), want) && time.Now().Before(passDeadline) {
					time.Sleep(time.Millisecond)
				}
				if !strings.Contains(logs.String(), want) || !strings.Contains(logs.String(), "kept_by_spec:100") || strings.Count(logs.String(), "deletion retirement pass") != 2 {
					t.Fatalf("one full pass did not finish with all counters: %s", logs.String())
				}
				if elapsed := time.Since(started); elapsed <= 5*time.Second {
					t.Fatalf("slow pass took %s, must cross the per-call five-second bound", elapsed)
				}
				for _, id := range ids {
					select {
					case got := <-completed:
						if got != id {
							t.Fatalf("completed visit=%s, want %s", got, id)
						}
					default:
						t.Fatalf("no completed visit for %s", id)
					}
				}
				t.Logf("completed one pass across all %d records through %s in %s; %s", len(ids), ids[len(ids)-1], time.Since(started), want)
			}
			closeTestMaster(t, h) // child bounds cancellation and all joins
			if active.Load() != 0 || maximum.Load() != 1 {
				t.Fatalf("background reads active=%d max=%d", active.Load(), maximum.Load())
			}
		})
	}
}

func TestRetirementWorkerJoinsBeforeStoresClose(t *testing.T) {
	if !retirementWorkerChild(t) {
		return
	}
	original, _ := retirementScanHost(t, "gone")
	cfg := original.cfg
	closeTestMaster(t, original)
	var h *Host
	entered := make(chan struct{})
	storeErr := make(chan error, 1)
	cfg.LayoutReadHead = func(ctx context.Context, _ lifecycle.VolumeSpec) (layout.Head, error) {
		close(entered)
		<-ctx.Done()
		time.Sleep(200 * time.Millisecond)
		_, err := h.boot.Store.Load()
		storeErr <- err
		return layout.Head{}, ctx.Err()
	}
	var err error
	h, err = New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.PruneUnusedSpecPlacements(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	h.Start()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("retirement worker did not start its read")
	}
	closeTestMaster(t, h)
	select {
	case err := <-storeErr:
		if err != nil {
			t.Fatalf("held read saw a closed store: %v", err)
		}
	default:
		t.Fatal("Close returned before the held read finished")
	}
}

func TestRetirementPassReportsOnlyPendingRecords(t *testing.T) {
	original, _ := retirementScanHost(t, "kept")
	cfg := original.cfg
	closeTestMaster(t, original)
	logs := &syncBuffer{}
	cfg.Logger = log.New(logs, "", 0)
	h, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeTestMaster(t, h) })
	if _, err := h.Lifecycle().Volumes.CreateVolume(lifecycle.VolumeSpec{VolumeID: "live", SizeBytes: 1 << 20, ReplicationFactor: 1}); err != nil {
		t.Fatal(err)
	}
	if err := h.PruneUnusedSpecPlacements(t.Context(), []string{"kept", "live"}); err != nil {
		t.Fatal(err)
	}
	h.Start() // no reader yet, so no worker: this test drives the passes
	h.cfg.LayoutReadHead = func(context.Context, lifecycle.VolumeSpec) (layout.Head, error) {
		return layout.Head{State: layout.StateDeleted}, nil
	}
	pass := func() int {
		if err := h.reconcileDeletedSpecVolumes(t.Context(), true, time.Now()); err != nil {
			t.Fatal(err)
		}
		return strings.Count(logs.String(), "deletion retirement pass")
	}
	if got := pass(); got != 2 || !strings.Contains(logs.String(), "eligible=1 reads=1") {
		t.Fatalf("pending pass lines=%d, want start and end with counters:\n%s", got, logs.String())
	}
	for i := 0; i < 3; i++ {
		if got := pass(); got != 2 {
			t.Fatalf("idle pass %d logged; pass lines=%d:\n%s", i, got, logs.String())
		}
	}
}
