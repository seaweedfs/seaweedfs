package durable

import (
	"fmt"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

func TestChunkStartupOutcomeRejectsOldGenerationAndCoalescesWake(t *testing.T) {
	h := &volHandle{recoverGen: 1}
	p := &DurableProvider{volumes: map[string]*volHandle{"v": h}, startupUpdates: make(chan struct{}, 1)}
	p.endChunkStartup(h, 1, nil)
	h.recoverGen = 2
	h.startupEnded = 0 // RecoverVolume invalidates the old generation under p.mu.
	p.endChunkStartup(h, 1, nil)
	if _, ok := p.ChunkStartupOutcome("v"); ok {
		t.Fatal("stale wait ended the new recovery")
	}
	p.endChunkStartup(h, 2, nil) // full wake channel must not discard the current latched result
	<-p.ChunkStartupUpdates()
	if gen, ok := p.ChunkStartupOutcome("v"); !ok || gen != 2 {
		t.Fatalf("current result lost: %d %v", gen, ok)
	}
	p.endChunkStartup(h, 1, nil)
	if gen, ok := p.ChunkStartupOutcome("v"); !ok || gen != 2 {
		t.Fatal("late old completion overwrote the current result")
	}
}

func TestChunkStartupExitRechecksGenerationBeforeChoice(t *testing.T) {
	h := &volHandle{recoverGen: 2, startupEnded: 2}
	p := &DurableProvider{volumes: map[string]*volHandle{"v": h}}
	calls := 0
	if p.ChooseChunkStartupExit("v", 1, func() { calls++ }) || calls != 0 {
		t.Fatal("stale observation selected process exit")
	}
	if !p.ChooseChunkStartupExit("v", 2, func() { calls++ }) || calls != 1 {
		t.Fatal("current result was not selectable")
	}
	p.closed = true
	if p.ChooseChunkStartupExit("v", 2, func() { calls++ }) || calls != 1 {
		t.Fatal("closed provider selected exit")
	}
}

func TestChunkStartupForeignProofIsGenerationBound(t *testing.T) {
	h := &volHandle{recoverGen: 1}
	p := &DurableProvider{volumes: map[string]*volHandle{"v": h}, startupUpdates: make(chan struct{}, 1)}
	p.endChunkStartup(h, 1, errChunkForeignClaim)
	if !p.ChunkStartupSuperseded("v", 1) || p.ChunkStartupSuperseded("other", 1) || p.ChunkStartupSuperseded("v", 2) {
		t.Fatal("foreign proof escaped volume or generation")
	}
	h.recoverGen = 2
	h.startupEnded = 0
	h.startupSuperseded = false
	p.endChunkStartup(h, 1, errChunkForeignClaim)
	p.endChunkStartup(h, 2, nil)
	if p.ChunkStartupSuperseded("v", 2) {
		t.Fatal("old foreign proof poisoned current retry")
	}
}

// A startup that ends on a HEAD written by a newer version is latched for
// that recovery only; another cause (a malformed HEAD) is not it.
func TestChunkStartupNewerVersionIsGenerationBound(t *testing.T) {
	h := &volHandle{recoverGen: 1}
	p := &DurableProvider{volumes: map[string]*volHandle{"v": h}, startupUpdates: make(chan struct{}, 1)}
	p.endChunkStartup(h, 1, fmt.Errorf("attach: %w", layout.ErrHeadNewerVersion))
	if !p.ChunkStartupNewerVersion("v", 1) || p.ChunkStartupNewerVersion("v", 2) || p.ChunkStartupNewerVersion("other", 1) {
		t.Fatal("the newer-version refusal escaped its volume or recovery generation")
	}
	h2 := &volHandle{recoverGen: 1}
	p2 := &DurableProvider{volumes: map[string]*volHandle{"v": h2}, startupUpdates: make(chan struct{}, 1)}
	p2.endChunkStartup(h2, 1, fmt.Errorf("attach: %w", layout.ErrMalformed))
	if p2.ChunkStartupNewerVersion("v", 1) {
		t.Fatal("a malformed HEAD was taken for a newer version")
	}
}
