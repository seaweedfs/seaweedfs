package durable_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// After a detach, also one whose outcome is not known, a clean close is not an end
// after which something goes on here. After one that did not happen it is.
func TestHostHoldNoLastStepAfterADetach(t *testing.T) {
	for name, c := range map[string]struct {
		mode string // of the detach's write to the record; "": it is done
		lost bool   // the record cannot be read after it
		want error
		none bool // no detach at all
		runs int
	}{
		"no detach":                {none: true, runs: 1},
		"detached":                 {},
		"the outcome is not known": {mode: "lost", lost: true, want: durable.ErrDetachOutcomeUnknown},
		"it did not happen":        {mode: "lost", want: durable.ErrDetachAborted, runs: 1},
	} {
		t.Run(name, func(t *testing.T) {
			hold, locks, runs := new(durable.HostHold), t.TempDir(), 0
			if err := hold.Take(locks, "v1"); err != nil {
				t.Fatal(err)
			}
			hold.OnCleanEnd(func() { runs++ })
			remote, p, _ := detachFixture(t, func(cfg *durable.ProviderConfig) {
				cfg.HostVolumeLock, cfg.VolumeLockDirTestOnly, cfg.HostHold = true, locks, hold
			})
			if !c.none {
				remote.set(func(r *faultRemote) {
					r.casMode = c.mode
					if c.lost {
						r.getHeadErr = errInjected
					}
				})
				if _, _, err := p.DetachVolume(context.Background(), "v1"); !errors.Is(err, c.want) {
					t.Fatalf("the detach: %v; want %v", err, c.want)
				}
			}
			if err := p.Close(); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := waits.Deadline(t, context.Background(), 20*time.Second)
			defer cancel()
			next := new(durable.HostHold)
			if err := waits.Poll(ctx, "the lock is let go", 5*time.Millisecond, func(context.Context) (bool, error) {
				return next.Take(locks, "v1") == nil, nil
			}); err != nil {
				t.Fatal(err)
			}
			defer next.End()
			if runs != c.runs {
				t.Errorf("the last step ran %d times; want %d", runs, c.runs)
			}
		})
	}
}
