package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"path"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// ErrConditionalHead refuses admission when the filer cannot demonstrate the
// conditional HEAD update contract. The probe touches only its fresh directory.
var ErrConditionalHead = errors.New("chunkstore: conditional HEAD startup probe failed")

// probeFiler retains the exact synchronous update verdict before LayoutStore
// normalizes NotFound and failed conditions to the same layout precondition.
// It belongs to one probe and its one update; ordinary callers are unchanged.
type probeFiler struct {
	Filer
	updateError error
}

func (f *probeFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	err := f.Filer.UpdateEntry(ctx, dir, e, expected)
	f.updateError = err
	return err
}

func (c *BCatalog) checkConditionalHead(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	id, err := layout.NewVolumeID()
	if err != nil {
		return fmt.Errorf("%w: probe identity: %v", ErrConditionalHead, err)
	}
	root := path.Join(c.base, ".startup-head-probe-"+id.String())
	wire := &probeFiler{Filer: c.f}
	st, err := NewLayoutStore(wire, c.b, root, id)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrConditionalHead, err)
	}
	h := layout.Unclaimed(id, nil)
	if err := st.UpdateHead(ctx, 0, h, layout.CauseCreate); err != nil {
		return fmt.Errorf("%w: create disposable %s: %v", ErrConditionalHead, root, err)
	}
	// Only a successful exclusive create establishes cleanup ownership. Cleanup
	// has its own bounded context, even when the exchange's context expires.
	defer func() {
		cleanup, done := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer done()
		if err := c.f.DeleteEntry(cleanup, root, layout.HeadName, nil); err != nil {
			log.Printf("chunkstore: WARNING conditional HEAD probe cleanup failed: leftover=%q error=%v", root, err)
			return
		}
		if err := c.f.DeleteEntry(cleanup, path.Dir(root), path.Base(root), nil); err != nil {
			log.Printf("chunkstore: WARNING conditional HEAD probe cleanup failed: leftover=%q error=%v", root, err)
		}
	}()
	// The exclusive create installed generation 1. No other actor knows this
	// random directory: expected generation 2 must be refused, not acknowledged.
	err = st.UpdateHead(ctx, 2, h, layout.CauseCreate)
	if !errors.Is(wire.updateError, ErrPrecondition) {
		return fmt.Errorf("%w: wrong-generation update of %s was not definitely refused: %v", ErrConditionalHead, root, err)
	}
	got, found, err := st.ReadHead(ctx)
	if err != nil || !found || got.Gen != 1 {
		return fmt.Errorf("%w: confirm unchanged %s: found=%v generation=%d error=%v", ErrConditionalHead, root, found, got.Gen, err)
	}
	before, _ := h.Encode()
	after, err := got.Encode()
	if err != nil || !bytes.Equal(before, after) {
		return fmt.Errorf("%w: wrong-generation update changed %s", ErrConditionalHead, root)
	}
	return nil
}
