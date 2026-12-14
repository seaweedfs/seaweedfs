package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"path"
	"strings"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// ErrConditionalHead refuses admission when the filer cannot demonstrate the
// conditional HEAD update contract. Only reserved disposable probe directories
// are touched; volume directories are excluded.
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

const (
	startupProbePrefix         = ".startup-head-probe-"
	startupProbeTimeout        = 10 * time.Second
	startupProbeCleanupTimeout = 5 * time.Second
)

// Only exact reserved directory names qualify. A volume directory always ends
// in -<8 hex>, whereas this suffix is 32 uninterrupted hex digits.
func isStartupProbe(e *filerpb.Entry) bool {
	if e == nil || !e.IsDirectory || !strings.HasPrefix(e.Name, startupProbePrefix) {
		return false
	}
	_, err := layout.ParseVolumeID(strings.TrimPrefix(e.Name, startupProbePrefix))
	return err == nil
}

// Capture names before waiting: another startup may still own an observed
// probe. Wait its entire exchange and cleanup budget, measured locally, before
// sweeping only those names. Newly created probes are never swept by this pass.
// Each RPC is bounded; a growing set of leftovers is not one fixed-time batch.
func (c *BCatalog) cleanStartupProbes(ctx context.Context) error {
	var names []string
	after := ""
	for {
		call, cancel := context.WithTimeout(ctx, startupProbeCleanupTimeout)
		entries, err := c.f.ListEntries(call, c.base, startupProbePrefix, after, 100)
		cancel()
		if err != nil {
			return fmt.Errorf("list leftover probes: %w", err)
		}
		for _, e := range entries {
			if isStartupProbe(e) {
				names = append(names, e.Name)
			}
		}
		if len(entries) < 100 {
			break
		}
		next := entries[len(entries)-1].Name
		if next <= after {
			return fmt.Errorf("list leftover probes did not advance at %q", after)
		}
		after = next
	}
	if len(names) == 0 {
		return nil
	}
	timer := time.NewTimer(startupProbeTimeout + startupProbeCleanupTimeout)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
	}
	for _, name := range names {
		root := path.Join(c.base, name)
		call, cancel := context.WithTimeout(ctx, startupProbeCleanupTimeout)
		err := c.f.DeleteEntry(call, root, layout.HeadName, nil)
		cancel()
		if err != nil {
			log.Printf("chunkstore: WARNING conditional HEAD probe cleanup failed: leftover=%q error=%v", root, err)
			continue
		}
		call, cancel = context.WithTimeout(ctx, startupProbeCleanupTimeout)
		err = c.f.DeleteEntry(call, c.base, name, nil)
		cancel()
		if err != nil {
			log.Printf("chunkstore: WARNING conditional HEAD probe cleanup failed: leftover=%q error=%v", root, err)
		}
	}
	return nil
}

func (c *BCatalog) checkConditionalHead(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, startupProbeTimeout)
	defer cancel()
	id, err := layout.NewVolumeID()
	if err != nil {
		return fmt.Errorf("%w: probe identity: %v", ErrConditionalHead, err)
	}
	root := path.Join(c.base, startupProbePrefix+id.String())
	wire := &probeFiler{Filer: c.f}
	st, err := NewLayoutStore(wire, c.b, root, id)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrConditionalHead, err)
	}
	h := layout.Unclaimed(id, nil)
	if err := st.UpdateHead(ctx, 0, h, layout.CauseCreate); err != nil {
		return fmt.Errorf("%w: create disposable %s: %w", ErrConditionalHead, root, err)
	}
	// Only a successful exclusive create establishes cleanup ownership. Cleanup
	// has its own bounded context, even when the exchange's context expires.
	defer func() {
		cleanup, done := context.WithTimeout(context.WithoutCancel(ctx), startupProbeCleanupTimeout)
		defer done()
		if err := c.f.DeleteEntry(cleanup, root, layout.HeadName, nil); err != nil {
			log.Printf("chunkstore: WARNING conditional HEAD probe cleanup failed: leftover=%q error=%v", root, err)
			return
		}
		if err := c.f.DeleteEntry(cleanup, path.Dir(root), path.Base(root), nil); err != nil {
			log.Printf("chunkstore: WARNING conditional HEAD probe cleanup failed: leftover=%q error=%v", root, err)
		}
	}()
	// The exclusive create installed generation 1: expected generation 2 must
	// be refused, not acknowledged. A concurrent sweep may instead make this
	// probe fail closed; it can never establish conditional support by deletion.
	err = st.UpdateHead(ctx, 2, h, layout.CauseCreate)
	if err != nil && !errors.Is(wire.updateError, ErrPrecondition) {
		return fmt.Errorf("%w: wrong-generation update of %s: %w", ErrConditionalHead, root, err)
	}
	if !errors.Is(wire.updateError, ErrPrecondition) {
		return fmt.Errorf("%w: wrong-generation update of %s was not definitely refused: %v", ErrConditionalHead, root, err)
	}
	got, found, err := st.ReadHead(ctx)
	if err != nil {
		return fmt.Errorf("%w: confirm unchanged %s: %w", ErrConditionalHead, root, err)
	}
	if !found || got.Gen != 1 {
		return fmt.Errorf("%w: confirm unchanged %s: found=%v generation=%d error=%v", ErrConditionalHead, root, found, got.Gen, err)
	}
	before, _ := h.Encode()
	after, err := got.Encode()
	if err != nil || !bytes.Equal(before, after) {
		return fmt.Errorf("%w: wrong-generation update changed %s", ErrConditionalHead, root)
	}
	c.chunkGuard = probeChunkCondition(ctx, c.f, root)
	log.Printf("chunkstore: metadata change guard: %s", c.MetadataGuard())
	return nil
}

// ProbeChunkGuard runs the startup probe for a catalog NewBCatalog opened
// (the sw-block commands that change metadata), so the stores it opens next
// send the chunk condition as DialBCatalog's do; a store takes the guard when
// it is opened. A failed probe leaves the guard off; it refuses nothing.
func (c *BCatalog) ProbeChunkGuard(ctx context.Context) {
	c.chunkGuard = false
	if _, ok := c.f.(ChunkConditionFiler); !ok {
		return
	}
	if err := c.checkConditionalHead(ctx); err != nil {
		log.Printf("chunkstore: WARNING %v; metadata change guard: %s", err, c.MetadataGuard())
	}
}

// probeChunkCondition asks the filer to rewrite the disposable probe HEAD
// only if it holds a chunk it does not have. A filer that enforces
// IF_CHUNKS_EQUAL refuses; one that predates it drops the unknown field and
// applies the write (the same entry, in a directory nothing else reads).
// Only a definite refusal turns the guard on; anything else leaves the
// page re-read as the only check. No version string is consulted.
func probeChunkCondition(ctx context.Context, f Filer, root string) bool {
	cf, ok := f.(ChunkConditionFiler)
	if !ok {
		return false
	}
	e, err := f.LookupEntry(ctx, root, layout.HeadName)
	if err != nil {
		log.Printf("chunkstore: WARNING chunk condition probe: read %s: %v", root, err)
		return false
	}
	absent := append(entryFids(e), "0,"+strings.TrimPrefix(path.Base(root), startupProbePrefix))
	err = cf.UpdateEntryIfChunks(ctx, root, e, nil, absent)
	if errors.Is(err, ErrPrecondition) {
		return true
	}
	if err != nil {
		log.Printf("chunkstore: WARNING chunk condition probe: update %s: %v", root, err)
	}
	return false
}
