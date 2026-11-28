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
	return r.fakeChunkRemote.CASHead(ctx, expected, next)
}
func (r *currentCutHeldRemote) GetHead(ctx context.Context) (chunkHead, error) {
	if err := r.wait(ctx, "settle"); err != nil {
		return chunkHead{}, err
	}
	return r.fakeChunkRemote.GetHead(ctx)
}
func currentCutJSON(t *testing.T, layer chunkLayer) map[string]any {
	t.Helper()
	raw, err := json.Marshal(struct {
		CurrentCut *CurrentCutStatus `json:",omitempty"`
	}{layer.Stats().CurrentCut})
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
	for _, phase := range []string{"upload", "commit", "settle"} {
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
			if !ok || cut["phase"] != phase {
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
			// A cancelled attempt must clear its status too, without publishing.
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
