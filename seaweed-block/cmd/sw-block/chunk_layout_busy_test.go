package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

func TestSnapshotDeleteCLILayoutBusyIsTypedRetryable(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		code string
	}{
		{"open clean transaction", fmt.Errorf("delete: %w", layout.ErrBusy), "layout_busy"},
		{"queue full remains specific", layout.ErrQueueFull, "queue_full"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := layoutCode(tc.err); got != tc.code {
				t.Errorf("layoutCode: %q; want %q", got, tc.code)
			}
			var out, diag bytes.Buffer
			exit := chunkResult("snapshot-delete", nil, tc.err, &out, &diag)
			answer := chunkErrorOut(t, out.String())
			if exit != chunkExitFailed || answer.Code != tc.code || !answer.Retryable {
				t.Fatalf("CLI delete: exit=%d answer=%+v; want failure with %s retryable", exit, answer, tc.code)
			}
		})
	}
}

func TestSnapshotDeleteCLIRetriesBusyWithSameIdentityWithinWindow(t *testing.T) {
	for _, neverReady := range []bool{false, true} {
		t.Run(fmt.Sprintf("neverReady=%v", neverReady), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				mem := newMemChunkStore()
				useMemChunkStore(t, mem)
				v := cliVolume(t, mem, "v1", "daily")
				cat, _ := chunkstore.NewBCatalog(mem, mem, defaultChunkPathCLI)
				st, _ := cat.Store(v)
				ctx, cancel := context.WithTimeout(context.Background(), 350*time.Millisecond)
				defer cancel()
				op, err := st.AdmitSnapshotDeleteOperation(ctx, "same-delete", "daily", func(context.Context) (uint64, error) { return 19, nil })
				if err != nil {
					t.Fatal(err)
				}
				calls := 0
				work := func(ctx context.Context, st *chunkstore.LayoutStore, running chunkstore.SnapshotOperation) error {
					calls++
					if running.ID != op.ID || running.Instance != op.Instance || running.Sequence != op.Sequence || *running.TargetGeneration != 19 {
						t.Fatal("busy retry changed the admitted target or identity")
					}
					if neverReady || calls < 3 {
						return layout.ErrBusy
					}
					_, err := st.AdvanceSnapshotOperation(ctx, running, "succeeded", json.RawMessage(`{"state":"deleted"}`), "")
					return err
				}
				var diag bytes.Buffer
				_, err = chunkCatalogSnapshotDeleteAnswer(ctx, cat, v, op, work, false, &diag)
				if neverReady {
					if !errors.Is(err, layout.ErrBusy) || ctx.Err() == nil || calls < 2 || calls > 4 {
						t.Fatalf("busy window: calls=%d ctx=%v err=%v", calls, ctx.Err(), err)
					}
				} else if err != nil || calls != 3 {
					t.Fatalf("retry after release: calls=%d err=%v", calls, err)
				}
			})
		})
	}
}
