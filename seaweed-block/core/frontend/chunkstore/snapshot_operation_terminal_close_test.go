package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

type heldTerminalFlagFiler struct {
	Filer
	reached chan struct{}
	release chan struct{}
	applied bool
}

func (f *heldTerminalFlagFiler) UpdateEntry(ctx context.Context, dir string, entry *filerpb.Entry, expected map[string][]byte) error {
	if string(entry.Extended[layoutKind]) != "snapshot-operation-index" {
		return f.Filer.UpdateEntry(ctx, dir, entry, expected)
	}
	close(f.reached)
	select {
	case <-f.release:
	case <-ctx.Done():
		return ctx.Err()
	}
	err := f.Filer.UpdateEntry(ctx, dir, entry, expected)
	f.applied = err == nil
	return err
}

// A terminal file may outlive its lagging index flag. Repairing that flag is
// not permission to answer from an incarnation closed while the CAS was held.
func TestSnapshotOperationTerminalReadmissionRechecksHeadAfterFlag(t *testing.T) {
	for _, state := range []string{"succeeded", "refused"} {
		for _, closed := range []bool{false, true} {
			name := state + "/live"
			if closed {
				name = state + "/closed"
			}
			t.Run(name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				_, _, original, _ := cleanFixture(t)
				faults := &operationIndexFaultFiler{Filer: original.f}
				seed, err := NewLayoutStore(faults, original.b, original.root, original.id)
				if err != nil {
					t.Fatal(err)
				}
				op, _, err := seed.CreateSnapshotOperation(ctx, "terminal-retry", "create", "daily", strings.Repeat("a", 64))
				if err != nil {
					t.Fatal(err)
				}
				var result []byte
				code := "original_refusal"
				if state == "succeeded" {
					result = []byte(`{"original":true}`)
					code = ""
				}
				faults.failKind = "snapshot-operation-index"
				if _, err := seed.AdvanceSnapshotOperation(ctx, op, state, result, code); err == nil {
					t.Fatal("flag fault did not interrupt terminal publication")
				}
				before, err := original.f.LookupEntry(ctx, original.operationDirectory(), operationReceiptName(op.Sequence))
				if err != nil {
					t.Fatal(err)
				}
				held := &heldTerminalFlagFiler{Filer: original.f, reached: make(chan struct{}), release: make(chan struct{})}
				retry, err := NewLayoutStore(held, original.b, original.root, original.id)
				if err != nil {
					t.Fatal(err)
				}
				type answer struct {
					op      SnapshotOperation
					created bool
					err     error
				}
				done := make(chan answer, 1)
				go func() {
					got, created, err := retry.CreateSnapshotOperation(ctx, op.ID, op.Verb, op.Name, op.Fingerprint)
					done <- answer{got, created, err}
				}()
				var once sync.Once
				release := func() { once.Do(func() { close(held.release) }) }
				joined := false
				defer func() {
					release()
					cancel()
					if !joined {
						select {
						case <-done:
						case <-time.After(2 * time.Second):
							t.Error("terminal retry did not join")
						}
					}
				}()
				select {
				case <-held.reached:
				case got := <-done:
					joined = true
					t.Fatalf("flag update not held: %+v", got)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				if closed {
					if _, err := layout.RunMarkDeleting(ctx, original, okDeleteAuthority{}); err != nil {
						t.Fatal(err)
					}
				}
				release()
				var got answer
				select {
				case got = <-done:
					joined = true
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				if !held.applied {
					t.Fatal("held flag CAS did not land; missing race witness")
				}
				after, err := original.f.LookupEntry(ctx, original.operationDirectory(), operationReceiptName(op.Sequence))
				if err != nil || !bytes.Equal(before.Content, after.Content) {
					t.Fatalf("terminal receipt bytes changed: %v", err)
				}
				if closed {
					if !errors.Is(got.err, layout.ErrVolumeDeleting) || got.created || got.op.ID != "" {
						t.Fatalf("closed volume answered after held terminal flag CAS: %+v", got)
					}
				} else if got.err != nil || got.created || got.op.State != state || got.op.Instance != op.Instance || !bytes.Equal(got.op.Result, result) {
					t.Fatalf("live retry lost original terminal answer: %+v", got)
				}
			})
		}
	}
}
