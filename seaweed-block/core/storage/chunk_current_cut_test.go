package storage

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"
)

type currentCutHeldRemote struct {
	*fakeChunkRemote
	phase            string
	entered, release chan struct{}
	once             sync.Once
	committed        bool
}

func (r *currentCutHeldRemote) wait(ctx context.Context, phase string) error {
	if r.phase != phase {
		return nil
	}
	r.once.Do(func() { close(r.entered) })
	select {
	case <-r.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (r *currentCutHeldRemote) Put(ctx context.Context, key string, data []byte) error {
	if err := r.wait(ctx, "upload"); err != nil {
		return err
	}
	return r.fakeChunkRemote.Put(ctx, key, data)
}
func (r *currentCutHeldRemote) CASHead(ctx context.Context, expected chunkHeadVersion, next chunkHead) (uint64, error) {
	if err := r.wait(ctx, "commit"); err != nil {
		return 0, err
	}
	gen, err := r.fakeChunkRemote.CASHead(ctx, expected, next)
	r.committed = err == nil
	return gen, err
}
func (r *currentCutHeldRemote) GetHead(ctx context.Context) (chunkHead, error) {
	if r.committed {
		if err := r.wait(ctx, "confirm"); err != nil {
			return chunkHead{}, err
		}
	}
	if err := r.wait(ctx, "settle"); err != nil {
		return chunkHead{}, err
	}
	return r.fakeChunkRemote.GetHead(ctx)
}
func currentCutJSON(t *testing.T, layer chunkLayer) map[string]any {
	t.Helper()
	snapshot := make(chan chunkLayerStats, 1)
	go func() { snapshot <- layer.Stats() }()
	var observed chunkLayerStats
	select {
	case observed = <-snapshot:
	case <-time.After(time.Second):
		t.Fatal("status blocked behind cut I/O")
	}
	raw, err := json.Marshal(struct {
		CurrentCut *CurrentCutStatus `json:",omitempty"`
	}{observed.CurrentCut})
	if err != nil {
		t.Fatal(err)
	}
	var status map[string]any
	if err = json.Unmarshal(raw, &status); err != nil {
		t.Fatal(err)
	}
	return status
}
func TestCurrentCutStatusNamesTheHeldPhaseAndClearsOnExit(t *testing.T) {
	for _, phase := range []string{"upload", "commit", "settle", "confirm"} {
		t.Run(phase, func(t *testing.T) {
			s, remote, layer, writes := precopyLayer(t, 1024, 0)
			if _, ok := currentCutJSON(t, layer)["CurrentCut"]; ok {
				t.Fatal("idle cut must be absent")
			}
			held := &currentCutHeldRemote{fakeChunkRemote: remote, phase: phase, entered: make(chan struct{}), release: make(chan struct{})}
			layer.remote = held
			if phase == "settle" {
				remote.mu.Lock()
				remote.casModes = []fakeCASMode{casUnknownNotApplied}
				remote.mu.Unlock()
			}
			writes.write(t, s, 1, 0x37)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			done := make(chan error, 1)
			var release sync.Once
			t.Cleanup(func() { release.Do(func() { close(held.release) }); cancel() })
			go func() { _, err := layer.Cut(ctx); done <- err }()
			select {
			case <-held.entered:
			case <-ctx.Done():
				t.Fatal("boundary not reached")
			}
			status := currentCutJSON(t, layer)
			cut, ok := status["CurrentCut"].(map[string]any)
			expectedPhase := phase
			if phase == "confirm" {
				expectedPhase = "commit"
			}
			if !ok || cut["phase"] != expectedPhase {
				t.Fatalf("held %s status=%v", phase, status)
			}
			started, err := time.Parse(time.RFC3339Nano, cut["started_at"].(string))
			if err != nil || started.IsZero() || started.After(time.Now()) {
				t.Fatalf("start=%v error=%v", started, err)
			}
			attemptTime, ok := cut["attempt_started_at"].(string)
			attemptStart, parseErr := time.Parse(time.RFC3339Nano, attemptTime)
			if !ok || parseErr != nil || attemptStart.After(started) {
				t.Fatalf("attempt start missing or newer than phase: %v", cut)
			}
			attempt := cut["attempt"].(float64)
			if attempt < 1 {
				t.Fatalf("attempt=%v", cut)
			}
			release.Do(func() { close(held.release) })
			select {
			case err := <-done:
				if (phase == "settle" && !errors.Is(err, errChunkCASOutcomeUnknown)) || (phase != "settle" && err != nil) {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal("cut did not finish")
			}
			if _, ok := currentCutJSON(t, layer)["CurrentCut"]; ok {
				t.Fatal("completed attempt remains current")
			}
			// A pre-cancelled attempt must clear its status too; in-flight cells follow below.
			cancelled, cancelNow := context.WithCancel(context.Background())
			cancelNow()
			if _, err := layer.Cut(cancelled); err == nil {
				t.Fatal("cancelled cut succeeded")
			}
			if _, ok := currentCutJSON(t, layer)["CurrentCut"]; ok {
				t.Fatal("failed attempt remains current")
			}
			assertEveryHeadIsPrefixImage(t, remote, writes)
		})
	}
}

func TestCurrentCutHeldCancellationRetainsTheObservedPublicationOutcome(t *testing.T) {
	for _, phase := range []string{"upload", "commit", "confirm"} {
		t.Run(phase, func(t *testing.T) {
			s, remote, layer, writes := precopyLayer(t, 1024, 0)
			base, err := remote.GetHead(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			held := &currentCutHeldRemote{fakeChunkRemote: remote, phase: phase, entered: make(chan struct{}), release: make(chan struct{})}
			layer.remote = held
			writes.write(t, s, 1, 0x52)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			finished := make(chan struct{})
			go func() { _, err := layer.Cut(ctx); done <- err; close(finished) }()
			t.Cleanup(func() {
				cancel()
				close(held.release)
				select {
				case <-finished:
				case <-time.After(time.Second):
					t.Error("cancelled cut did not join")
				}
			})
			select {
			case <-held.entered:
			case <-time.After(5 * time.Second):
				t.Fatal("held boundary not reached")
			}
			status := currentCutJSON(t, layer)
			if status["CurrentCut"] == nil {
				t.Fatal("in-flight attempt absent")
			}
			cancel()
			select {
			case err := <-done:
				if err == nil {
					t.Fatal("held cancelled cut returned success")
				}
			case <-time.After(time.Second):
				t.Fatal("cancel did not release cut")
			}
			if currentCutJSON(t, layer)["CurrentCut"] != nil {
				t.Fatal("cancelled attempt still current")
			}
			head, err := remote.GetHead(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			expectedGen := base.Gen
			if phase == "confirm" {
				expectedGen++
			}
			if head.Gen != expectedGen {
				t.Fatalf("phase=%s persisted generation=%d want=%d", phase, head.Gen, expectedGen)
			}
			if pending := layer.Stats().PendingUnresolved; pending != (phase != "upload") {
				t.Fatalf("phase=%s pending=%t", phase, pending)
			}
			assertEveryHeadIsPrefixImage(t, remote, writes)
		})
	}
}
