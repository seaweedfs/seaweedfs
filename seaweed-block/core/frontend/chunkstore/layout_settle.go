package chunkstore

import (
	"context"
	"errors"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// Rule 2's settlement of a lost reply, run in the background by a bound
// store (no model row maps it yet).

// settleSoon settles a lost reply at once rather than at the next record
// write (rule 2: an unknown result reads the record first): one run per
// binding reads the record through its serialised point (ReadHead, which
// accepts an own landed write and resends one that did not land) and tries
// again while the store is away, until the reply is settled, the binding is
// lost or this store is no longer bound to it. Until then the binding sends
// no other record write (Binding.Before).
func (s *LayoutStore) settleSoon(b *layout.Binding) {
	if !b.StartSettler() {
		return
	}
	go func() {
		if h := settleHoldTestHook; h != nil {
			h()
		}
		wait := 100 * time.Millisecond
		released := b.Context() // ends when the process releases the binding (its close)
		for {
			for b.Pending() && s.binding() == b && released.Err() == nil {
				ctx, cancel := context.WithTimeout(released, settleReadTimeout)
				_, _, err := s.ReadHead(ctx)
				cancel()
				if errors.Is(err, layout.ErrNotSent) { // never again: what was lost stays unknown
					b.EndSettler()
					return
				}
				if err == nil || !b.Pending() {
					continue // settled, or a resend outcome to read again at once
				}
				backoff := time.NewTimer(wait)
				select {
				case <-backoff.C:
				case <-released.Done():
				}
				backoff.Stop()
				wait = min(2*wait, 5*time.Second)
			}
			if released.Err() != nil { // released: end now, sending nothing more
				b.EndSettler()
				return
			}
			if h := settleRetireTestHook; h != nil {
				h()
			}
			// Retire under the serialised point every record write holds
			// when it starts a run: a reply lost after this check starts a
			// new run (the flag is clear); one lost before it is seen here.
			unlock := b.LockSettle()
			if b.Pending() && s.binding() == b {
				unlock()
				continue
			}
			b.EndSettler()
			unlock()
			return
		}
	}()
}

// settleHoldTestHook, tests only, holds a settlement run before its first read.
var settleHoldTestHook func()

// settleRetireTestHook, tests only, runs when a settlement run has found
// nothing pending and is about to end.
var settleRetireTestHook func()

// settleReadTimeout bounds one settlement read (or its resend).
const settleReadTimeout = 10 * time.Second
